"""Self-test suite for the shared artifact volume.

Run inside the container (or locally with the app on PYTHONPATH)::

    python scripts/selftest.py

The suite uses its own throw-away artifact root, so it never touches the
seeded demo data. It verifies:

  1. per-project inode de-duplication (one inode billed once per project)
  2. cross-project hard links bill independently but consume no extra inode
  3. a successful handover is a same-volume rename that preserves hard links
  4. quota rejection leaves the source directory exactly where it was
  5. name-conflict rejection leaves the source directory exactly where it was
  6. shared inodes are not double-billed on handover (shared-bytes delta)
  7. concurrency: a small handover completes while a large accounting walk is
     still running, and both projects end in a consistent state
  8. concurrency: two handovers racing for the same source directory, one
     wins and the other fails cleanly
  9. unsafe path components are rejected
 10. accounting-time drift is re-validated against commit-time state
 11. refresh/handover interleaving: one handover landing during an overview
     still yields a complete, single-epoch snapshot (directory ownership
     appears in exactly one project, usages match an independent re-walk)
 12. back-to-back handovers can exhaust the bounded refresh attempts, raising
     overview_unavailable while leaving the disk consistent
 13. failure rollback visibility: a refresh can only see the pre-handover or
     the fully rolled-back state, never a half-moved tree; and an overview
     walking the scanned project never blocks a small handover
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from storage import (  # noqa: E402
    MAX_OVERVIEW_ATTEMPTS,
    HandoverError,
    OverviewUnavailable,
    Store,
    account_tree,
)

PASS = 0
FAIL = 0


def check(label: str, condition: bool, detail: str = "") -> None:
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  PASS  {label}")
    else:
        FAIL += 1
        print(f"  FAIL  {label} {detail}")


def write(path: str, size: int, tag: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    line = f"t:{tag}\n".encode()
    with open(path, "wb") as fh:
        left = size
        while left:
            chunk = line[: min(left, len(line))]
            fh.write(chunk)
            left -= len(chunk)


def link(src: str, dst: str) -> None:
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    os.link(src, dst)


def new_store(root: str, quotas: dict | None = None) -> Store:
    os.makedirs(os.path.join(root, "projects"), exist_ok=True)
    cfg = os.path.join(root, "config")
    os.makedirs(cfg, exist_ok=True)
    import json

    with open(os.path.join(cfg, "quotas.json"), "w", encoding="utf-8") as fh:
        json.dump(quotas or {}, fh)
    return Store(root=root)


# --------------------------------------------------------------------- tests
def test_inode_dedup(root: str) -> None:
    print("\n[1] 项目内 inode 去重计费")
    store = new_store(root)
    p = os.path.join(root, "projects", "p1")
    write(os.path.join(p, "d", "a.bin"), 5_000, "a")
    write(os.path.join(p, "d", "b.bin"), 7_000, "b")
    link(os.path.join(p, "d", "a.bin"), os.path.join(p, "d", "a-link.bin"))
    write(os.path.join(p, "e", "c.bin"), 3_000, "c")
    link(os.path.join(p, "d", "b.bin"), os.path.join(p, "e", "b-link.bin"))

    detail = store.project_detail("p1")
    # inodes: a(5000), b(7000), c(3000) -> 15000 from 5 file entries
    check("项目用量按唯一 inode 计 = 15000", detail["usage_bytes"] == 15_000,
          f"got {detail['usage_bytes']}")
    check("唯一 inode 数 = 3", detail["unique_inodes"] == 3,
          f"got {detail['unique_inodes']}")
    check("文件条目仍为 5（硬链接各算一个条目）", detail["file_entries"] == 5,
          f"got {detail['file_entries']}")
    d = next(x for x in detail["directories"] if x["name"] == "d")
    check("子目录 d 同样去重 = 12000", d["usage_bytes"] == 12_000,
          f"got {d['usage_bytes']}")


def test_cross_project_links(root: str) -> None:
    print("\n[2] 跨项目硬链接：各项目独立计费")
    store = new_store(root)
    pa = os.path.join(root, "projects", "alpha")
    pb = os.path.join(root, "projects", "beta")
    write(os.path.join(pa, "data", "shared.bin"), 100_000, "s")
    write(os.path.join(pa, "data", "own.bin"), 40_000, "o")
    link(
        os.path.join(pa, "data", "shared.bin"),
        os.path.join(pb, "inbox", "shared.bin"),
    )
    a = store.project_detail("alpha")
    b = store.project_detail("beta")
    check("alpha 计费 140000", a["usage_bytes"] == 140_000, f"got {a['usage_bytes']}")
    check("beta 计费 100000", b["usage_bytes"] == 100_000, f"got {b['usage_bytes']}")
    ino_a = os.stat(os.path.join(pa, "data", "shared.bin")).st_ino
    ino_b = os.stat(os.path.join(pb, "inbox", "shared.bin")).st_ino
    check("两文件确为同一 inode", ino_a == ino_b, f"{ino_a} != {ino_b}")
    check("磁盘链接计数 = 2",
          os.stat(os.path.join(pb, "inbox", "shared.bin")).st_nlink == 2)


def test_successful_handover_preserves_links(root: str) -> None:
    print("\n[3] 成功移交：同卷 rename，硬链接保留")
    store = new_store(root, quotas={"alpha": 10 ** 9, "beta": 10 ** 9})
    pa = os.path.join(root, "projects", "alpha")
    pb = os.path.join(root, "projects", "beta")
    write(os.path.join(pa, "ship", "f1.bin"), 9_000, "f1")
    write(os.path.join(pa, "keep", "f2.bin"), 2_000, "f2")
    link(os.path.join(pa, "ship", "f1.bin"),
         os.path.join(pa, "keep", "f1-link.bin"))
    # External hard link into the moving directory must survive the rename.
    write(os.path.join(pb, "other", "anchor.bin"), 5_000, "anchor")
    link(os.path.join(pb, "other", "anchor.bin"),
         os.path.join(pa, "ship", "anchor-link.bin"))

    before_dev = os.stat(os.path.join(pa, "ship", "f1.bin")).st_dev
    before_ino = os.stat(os.path.join(pa, "ship", "f1.bin")).st_ino
    result = store.handover("alpha", "beta", "ship")

    check("接口返回成功", result["status"] == "ok")
    check("来源目录已消失", not os.path.exists(os.path.join(pa, "ship")))
    check("目标目录已存在", os.path.isdir(os.path.join(pb, "ship")))
    st = os.stat(os.path.join(pb, "ship", "f1.bin"))
    check("移动后 inode 不变（硬链接保留）", st.st_ino == before_ino)
    check("移动后仍在同一设备/卷", st.st_dev == before_dev)
    check("指向同 inode 的跨项目链接仍有效",
          os.path.exists(os.path.join(pa, "keep", "f1-link.bin"))
          and os.stat(os.path.join(pa, "keep", "f1-link.bin")).st_ino == before_ino)
    check("anchor 链接计数仍为 2",
          os.stat(os.path.join(pb, "ship", "anchor-link.bin")).st_nlink == 2)
    detail = store.project_detail("alpha")
    check("alpha 移走后用量 = 11000（f2 + f1 仍经 keep 链接计费一次）",
          detail["usage_bytes"] == 11_000, f"got {detail['usage_bytes']}")


def test_quota_rejection_keeps_source(root: str) -> None:
    print("\n[4] 超额拒绝：原目录留在来源项目")
    store = new_store(root, quotas={"small": 100_000, "big": 10 ** 9})
    ps = os.path.join(root, "projects", "small")
    pb = os.path.join(root, "projects", "big")
    write(os.path.join(pb, "bulk", "x.bin"), 80_000, "x")
    write(os.path.join(pb, "bulk", "y.bin"), 40_000, "y")
    # Target keeps unrelated content in a differently named directory so that
    # the rejection is purely the quota, not a name conflict.
    write(os.path.join(ps, "existing", "old.bin"), 10_000, "e")
    src_before = account_tree(os.path.join(pb, "bulk"))
    try:
        store.handover("big", "small", "bulk")
        check("应抛出 quota_exceeded", False)
    except HandoverError as exc:
        check("错误码 = quota_exceeded", exc.code == "quota_exceeded", exc.code)
        check("携带核算明细",
              exc.details.get("projected_usage_bytes") == 130_000
              and exc.details.get("quota_bytes") == 100_000
              and exc.details.get("current_usage_bytes") == 10_000
              and exc.details.get("delta_bytes") == 120_000,
              str(exc.details))
    check("来源 bulk 原样保留", os.path.isdir(os.path.join(pb, "bulk")))
    check("来源项目用量未变化",
          account_tree(os.path.join(pb, "bulk")).usage_bytes == src_before.usage_bytes)
    check("目标项目未新增 bulk 目录",
          not os.path.exists(os.path.join(ps, "bulk")))
    check("目标原有内容完好",
          os.path.exists(os.path.join(ps, "existing", "old.bin")))
    check("失败事件已记录",
          any(e["status"] == "failed" and e["code"] == "quota_exceeded"
              for e in store.events()))


def test_name_conflict_keeps_source(root: str) -> None:
    print("\n[5] 重名拒绝：原目录留在来源项目")
    store = new_store(root, quotas={"a": 10 ** 9, "b": 10 ** 9})
    pa = os.path.join(root, "projects", "a")
    pb = os.path.join(root, "projects", "b")
    write(os.path.join(pa, "dup", "src.bin"), 1_000, "s")
    write(os.path.join(pb, "dup", "dst.bin"), 2_000, "d")
    try:
        store.handover("a", "b", "dup")
        check("应抛出 name_conflict", False)
    except HandoverError as exc:
        check("错误码 = name_conflict", exc.code == "name_conflict", exc.code)
    check("来源 dup 原样保留",
          os.path.isdir(os.path.join(pa, "dup"))
          and os.path.exists(os.path.join(pa, "dup", "src.bin")))
    check("目标 dup 内容未被改动",
          os.path.exists(os.path.join(pb, "dup", "dst.bin"))
          and not os.path.exists(os.path.join(pb, "dup", "src.bin")))


def test_shared_inode_delta(root: str) -> None:
    print("\n[6] 共享 inode 移交时不重复计费")
    store = new_store(root, quotas={"a": 10 ** 9, "b": 10 ** 9})
    pa = os.path.join(root, "projects", "a")
    pb = os.path.join(root, "projects", "b")
    # Target already owns shared.bin via its own hard link.
    write(os.path.join(pa, "pack", "shared.bin"), 30_000, "sh")
    write(os.path.join(pa, "pack", "new.bin"), 12_000, "new")
    link(os.path.join(pa, "pack", "shared.bin"),
         os.path.join(pb, "cache", "shared.bin"))
    result = store.handover("a", "b", "pack")
    check("共享 inode 数 = 1", result["shared_inodes"] == 1,
          str(result["shared_inodes"]))
    check("共享免计字节 = 30000", result["shared_bytes"] == 30_000,
          str(result["shared_bytes"]))
    # Target had 30000, only the 12000 of genuinely new inode is added.
    check("实际增量 = 12000", result["delta_bytes"] == 12_000,
          str(result["delta_bytes"]))
    check("目标移交流量 = 42000",
          store.project_detail("b")["usage_bytes"] == 42_000)
    check("事件记录与实际一致",
          store.events()[-1]["delta_bytes"] == 12_000)


def test_concurrent_large_and_small(root: str) -> None:
    print("\n[7] 并发：大目录核算期间，小目录可先移入同一目标")
    store = new_store(
        root,
        quotas={"src": 10 ** 9, "dst": 10 ** 9, "other": 10 ** 9},
    )
    src = os.path.join(root, "projects", "src")
    dst = os.path.join(root, "projects", "dst")
    other = os.path.join(root, "projects", "other")

    # Large directory: enough files that the walk is still inside the
    # accounting callback when the small handover runs.
    big = os.path.join(src, "big")
    os.makedirs(big, exist_ok=True)
    for i in range(600):
        write(os.path.join(big, f"f{i:04d}.bin"), 4_096, f"big{i}")
    write(os.path.join(other, "small", "s.bin"), 7_000, "small")
    # Give the otherwise-empty target project a real directory entry.
    os.makedirs(os.path.join(dst, "placeholder"), exist_ok=True)

    large_entered = threading.Event()
    release_large = threading.Event()
    errors: list[BaseException] = []

    def gate(path: str) -> None:
        if os.path.basename(path.rstrip(os.sep)) == "big":
            large_entered.set()
            release_large.wait(timeout=10)

    store.accounting_callback = gate

    def large_job() -> None:
        try:
            store.handover("src", "dst", "big")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    t = threading.Thread(target=large_job)
    t.start()
    check("大目录核算已开始且尚未提交", large_entered.wait(timeout=5))

    start = time.monotonic()
    small_result = store.handover("other", "dst", "small")
    elapsed = time.monotonic() - start
    check("小目录在大目录核算期间直接完成（未被阻塞）",
          small_result["status"] == "ok" and elapsed < 5,
          f"elapsed={elapsed:.2f}s")
    check("小目录已先落入同一目标 dst",
          os.path.isdir(os.path.join(dst, "small")))

    release_large.set()
    t.join(timeout=15)
    check("大目录核算线程正常结束", not t.is_alive())
    check("并发过程无异常", not errors, str(errors))

    # Reconcile post-handover state against a fresh full walk.
    dst_detail = store.project_detail("dst")
    expected = account_tree(dst)
    check("dst 接口用量与独立重算一致",
          dst_detail["usage_bytes"] == expected.usage_bytes,
          f"{dst_detail['usage_bytes']} != {expected.usage_bytes}")
    check("dst 同时包含 small 与 big",
          os.path.isdir(os.path.join(dst, "small"))
          and os.path.isdir(os.path.join(dst, "big")))
    check("src 中 big 已移走", not os.path.exists(os.path.join(src, "big")))
    check("other 中 small 已移走",
          not os.path.exists(os.path.join(other, "small")))
    big_account = account_tree(os.path.join(dst, "big"))
    check("big 600 个文件全部到达", big_account.file_entries == 600,
          str(big_account.file_entries))
    check("成功事件数 = 2",
          sum(1 for e in store.events() if e["status"] == "success") == 2)


def test_race_same_source(root: str) -> None:
    print("\n[8] 并发：同一来源目录竞争，一成一败且无丢失")
    store = new_store(root, quotas={"s": 10 ** 9, "x": 10 ** 9, "y": 10 ** 9})
    ps = os.path.join(root, "projects", "s")
    os.makedirs(os.path.join(root, "projects", "x", "placeholder"), exist_ok=True)
    os.makedirs(os.path.join(root, "projects", "y", "placeholder"), exist_ok=True)
    write(os.path.join(ps, "hot", "h.bin"), 4_242, "h")
    outcomes: list[str] = []
    lock = threading.Lock()

    def job(target: str) -> None:
        try:
            store.handover("s", target, "hot")
            with lock:
                outcomes.append(f"{target}:ok")
        except HandoverError as exc:
            with lock:
                outcomes.append(f"{target}:{exc.code}")

    threads = [threading.Thread(target=job, args=(t,)) for t in ("x", "y")]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=10)
    check("恰好一个成功", outcomes.count("x:ok") + outcomes.count("y:ok") == 1,
          str(outcomes))
    check("另一个干净失败（directory_not_found）",
          "x:directory_not_found" in outcomes or "y:directory_not_found" in outcomes,
          str(outcomes))
    landed = [t for t in ("x", "y") if os.path.isdir(
        os.path.join(root, "projects", t, "hot"))]
    check("目录物理上只存在于一个项目", landed.__len__() == 1, str(landed))
    check("来源项目已无 hot", not os.path.exists(os.path.join(ps, "hot")))


def test_unsafe_names(root: str) -> None:
    print("\n[9] 非法路径组件拒绝")
    store = new_store(root)
    for bad in ("../etc", "a/b", "", ".", ".."):
        try:
            store.handover("s", "t", bad)
            check(f"拒绝 {bad!r}", False)
        except HandoverError as exc:
            check(f"拒绝 {bad!r}", exc.code == "invalid_name" or exc.code == "invalid_handover")
        except ValueError:
            check(f"拒绝 {bad!r}", True)


def test_concurrent_modification_revalidation(root: str) -> None:
    print("\n[10] 核算期间来源被改动：按提交时实际状态重新核算")
    store = new_store(root, quotas={"s": 10 ** 9, "t": 10 ** 9})
    ps = os.path.join(root, "projects", "s")
    pt = os.path.join(root, "projects", "t")
    os.makedirs(os.path.join(pt, "placeholder"), exist_ok=True)
    drift = os.path.join(ps, "drift")
    os.makedirs(drift, exist_ok=True)
    for i in range(300):
        write(os.path.join(drift, f"f{i:04d}.bin"), 4_096, f"f{i}")
    write(os.path.join(drift, "old.bin"), 10_000, "old")
    seen = {"count": 0}

    def mutate_mid_walk(path: str) -> None:
        # Deterministic injection point: grow the tree while it is being walked.
        seen["count"] += 1
        if seen["count"] == 50:
            write(os.path.join(drift, "new.bin"), 4_000, "new")

    store.per_file_callback = mutate_mid_walk

    expected = 300 * 4_096 + 10_000 + 4_000  # 1242800
    result = store.handover("s", "t", "drift")
    check("注入点在遍历过程中触发", seen["count"] >= 50)
    check("标记了提交时重新核算", result["revalidated_at_commit"] is True)
    check("增量按提交时实际状态 = 1242800", result["delta_bytes"] == expected,
          str(result["delta_bytes"]))
    check("目标目录含新增文件 new.bin",
          os.path.exists(os.path.join(pt, "drift", "new.bin")))
    check("目标实际用量与重新核算一致",
          store.project_detail("t")["usage_bytes"] == expected)


def test_overview_interleaved_with_one_handover(root: str) -> None:
    print("\n[11] 刷新与移交交错：只发生一次移交，仍拿到完整一致快照")
    store = new_store(
        root,
        quotas={"p1": 10 ** 9, "p2": 10 ** 9, "p3": 10 ** 9},
    )
    base = os.path.join(root, "projects")
    write(os.path.join(base, "p1", "docs", "a.bin"), 12_000, "a")
    write(os.path.join(base, "p1", "docs", "b.bin"), 8_000, "b")
    write(os.path.join(base, "p1", "keep", "k.bin"), 5_000, "k")
    write(os.path.join(base, "p2", "build", "c.bin"), 20_000, "c")
    os.makedirs(os.path.join(base, "p3", "placeholder"), exist_ok=True)

    started = threading.Event()
    proceed = threading.Event()
    handed_over = threading.Event()

    # Fire exactly one handover while the overview is between project walks.
    # The callback is invoked on every retry attempt too, so the gate ensures
    # only the first pass actually moves the directory.
    def handover_mid_overview(name: str) -> None:
        if name == "p1" and not handed_over.is_set():
            started.set()
            proceed.wait(timeout=10)
            if not handed_over.is_set():
                store.handover("p1", "p2", "docs")
                handed_over.set()

    store.overview_project_callback = handover_mid_overview
    started_overview = threading.Event()

    def overview_job() -> None:
        started_overview.set()
        try:
            test_overview_interleaved_with_one_handover.result = store.overview()
        except BaseException as exc:  # noqa: BLE001 - surface thread failures
            test_overview_interleaved_with_one_handover.error = exc

    test_overview_interleaved_with_one_handover.error = None
    t = threading.Thread(target=overview_job)
    t.start()
    check("总览遍历已开始", started_overview.wait(timeout=5))
    check("总览走到 p1 并被挂起", started.wait(timeout=5))
    proceed.set()
    t.join(timeout=20)
    check("总览线程正常结束", not t.is_alive())
    check("总览线程无异常",
          test_overview_interleaved_with_one_handover.error is None,
          str(test_overview_interleaved_with_one_handover.error))

    snap = test_overview_interleaved_with_one_handover.result
    check("返回带纪元的一致快照", snap["snapshot"]["consistent"] is True
          and isinstance(snap["snapshot"]["epoch"], int))
    check("一次移交后总览至少重试了 1 次", snap["snapshot"]["attempts"] >= 2,
          str(snap["snapshot"]["attempts"]))

    by_name = {p["name"]: p for p in snap["projects"]}
    check("三个项目全部在快照中", set(by_name) == {"p1", "p2", "p3"},
          str(set(by_name)))

    # Directory ownership: docs must appear in exactly one project's listing
    # (never both, neither missing).
    owners = {
        name: any(d["name"] == "docs" for d in p["directories"])
        for name, p in by_name.items()
    }
    check("docs 目录归属唯一（仅 p2 持有）",
          owners == {"p1": False, "p2": True, "p3": False}, str(owners))

    # Every returned usage matches an independent full re-walk on the now
    # stable disk, and inode dedup holds.
    for name, p in by_name.items():
        expected = account_tree(os.path.join(base, name))
        check(f"{name} 快照用量与独立重算一致 = {expected.usage_bytes}",
              p["usage_bytes"] == expected.usage_bytes,
              f"{p['usage_bytes']} != {expected.usage_bytes}")
        check(f"{name} 唯一 inode 数与独立重算一致",
              p["unique_inodes"] == expected.unique_inodes)
        dir_names = {d["name"] for d in p["directories"]}
        real_dirs = {
            n for n in os.listdir(os.path.join(base, name))
            if os.path.isdir(os.path.join(base, name, n))
        }
        check(f"{name} 目录清单与盘面完全一致", dir_names == real_dirs,
              f"{dir_names} != {real_dirs}")

    check("p1 盘面上已无 docs", not os.path.exists(os.path.join(base, "p1", "docs")))
    check("p2 盘面上已有 docs", os.path.isdir(os.path.join(base, "p2", "docs")))
    check("成功事件数 = 1",
          sum(1 for e in store.events() if e["status"] == "success") == 1)


test_overview_interleaved_with_one_handover.result = None
test_overview_interleaved_with_one_handover.error = None


def test_back_to_back_handovers_exhaust_refresh(root: str) -> None:
    print("\n[12] 移交接连发生：总览重试耗尽后报 overview_unavailable，盘面仍一致")
    store = new_store(
        root,
        quotas={"src": 10 ** 9, "dst": 10 ** 9},
    )
    base = os.path.join(root, "projects")
    # More directories than MAX_OVERVIEW_ATTEMPTS * projects, so every retry
    # attempt still finds something to move and the epoch advances each time.
    for i in range(15):
        write(os.path.join(base, "src", f"d{i:02d}", "f.bin"), 1_000 + i, f"d{i}")
    os.makedirs(os.path.join(base, "dst", "placeholder"), exist_ok=True)

    # Every project step of every overview attempt lands another handover, so
    # the epoch advances inside every attempt and consistency is unreachable.
    def churn(_name: str) -> None:
        remaining = sorted(
            n for n in os.listdir(os.path.join(base, "src"))
            if os.path.isdir(os.path.join(base, "src", n))
        )
        if remaining:
            store.handover("src", "dst", remaining[0])

    store.overview_project_callback = churn
    attempts_before = store.overview_attempts
    raised = False
    try:
        store.overview()
    except OverviewUnavailable as exc:
        raised = True
        check("错误码 = overview_unavailable", exc.code == "overview_unavailable")
        check("明细携带尝试次数", exc.details.get("attempts") is not None)
    check("重试耗尽后抛出 OverviewUnavailable", raised)
    check(f"恰好尝试 {store.overview_attempts - attempts_before} 次",
          store.overview_attempts - attempts_before == MAX_OVERVIEW_ATTEMPTS)

    # The disk itself stays coherent: every directory exists in exactly one
    # project and no bytes were lost or duplicated.
    src_dirs = {n for n in os.listdir(os.path.join(base, "src"))
                if os.path.isdir(os.path.join(base, "src", n))}
    dst_dirs = {n for n in os.listdir(os.path.join(base, "dst"))
                if os.path.isdir(os.path.join(base, "dst", n))}
    check("移交过的目录在 src 与 dst 中不重不漏",
          src_dirs.isdisjoint(dst_dirs - {"placeholder"})
          and len(src_dirs) + len(dst_dirs - {"placeholder"}) == 15,
          f"{src_dirs} | {dst_dirs}")
    total_after = (
        account_tree(os.path.join(base, "src")).usage_bytes
        + account_tree(os.path.join(base, "dst")).usage_bytes
    )
    expected_total = sum(1_000 + i for i in range(15))
    check("全盘总用量无丢失", total_after == expected_total,
          f"{total_after} != {expected_total}")

    # After the storm ends, the next refresh immediately succeeds.
    store.overview_project_callback = None
    snap = store.overview()
    check("盘面稳定后下次刷新成功且一致", snap["snapshot"]["consistent"] is True)
    check("稳定后刷新一次完成", snap["snapshot"]["attempts"] == 1)


def test_rollback_and_inflight_visibility(root: str) -> None:
    print("\n[13] 失败回滚：刷新只见移交前或回滚后的稳定盘面，且不阻塞小移交")
    store = new_store(
        root,
        quotas={"s": 10 ** 9, "t": 10 ** 9, "u": 10 ** 9},
    )
    base = os.path.join(root, "projects")
    write(os.path.join(base, "s", "pkg", "a.bin"), 9_000, "a")
    write(os.path.join(base, "s", "pkg", "b.bin"), 3_000, "b")
    os.makedirs(os.path.join(base, "t", "placeholder"), exist_ok=True)
    os.makedirs(os.path.join(base, "u", "placeholder"), exist_ok=True)
    write(os.path.join(base, "u", "small", "s.bin"), 2_500, "small")

    entered = threading.Event()
    release = threading.Event()
    seen_during_commit = []
    outcome: dict = {}

    # After the rename, while the commit section is still in flight, grow one
    # moved file so the post-rename verification walk no longer matches the
    # projection computed before the rename. The commit then rolls the rename
    # back inside the same section.
    def mutating_gate(info: dict) -> None:
        # Only the doomed pkg handover is tampered with; the small handover
        # sharing this store must keep its post-rename verification intact.
        if info["directory"] != "pkg":
            return
        with open(os.path.join(info["dst_dir"], "a.bin"), "ab") as fh:
            fh.write(b"x")
        entered.set()
        seen_during_commit.append(store._stable_state())
        release.wait(timeout=10)

    store.post_rename_callback = mutating_gate

    def doomed_handover() -> None:
        try:
            store.handover("s", "t", "pkg")
        except HandoverError as exc:
            outcome["error"] = exc

    th = threading.Thread(target=doomed_handover)
    th.start()
    check("移交已进入提交后阶段", entered.wait(timeout=10))

    # While the commit is in flight (tree already renamed), an overview must
    # wait rather than publish the half-moved state.
    def concurrent_overview() -> None:
        outcome["snap"] = store.overview()

    ov = threading.Thread(target=concurrent_overview)
    ov.start()
    time.sleep(0.3)
    check("总览在提交进行中等待而不是返回中间态", ov.is_alive())
    check("进行中标记对刷新可见",
          all(busy is True for _e, busy in seen_during_commit),
          str(seen_during_commit))

    # A small handover's accounting walk must not be blocked by the waiting
    # overview: walks never hold the commit lock.
    small_started = threading.Event()
    store.accounting_callback = lambda path: (
        small_started.set() if path.endswith("small") else None
    )

    def small_job() -> None:
        outcome["small"] = store.handover("u", "t", "small")

    small_thread = threading.Thread(target=small_job)
    small_thread.start()
    check("小移交的核算阶段未被总览阻塞", small_started.wait(timeout=5))

    release.set()
    th.join(timeout=15)
    small_thread.join(timeout=15)
    ov.join(timeout=20)
    check("所有线程正常结束",
          not (th.is_alive() or ov.is_alive() or small_thread.is_alive()))

    err = outcome.get("error")
    check("被篡改的移交以 verification_failed 失败并回滚",
          err is not None and err.code == "verification_failed"
          and err.details.get("rolled_back") is True,
          str(err))
    check("回滚后 pkg 回到来源项目 s",
          os.path.isdir(os.path.join(base, "s", "pkg")))
    check("目标项目 t 中没有残留 pkg",
          not os.path.exists(os.path.join(base, "t", "pkg")))
    check("小移交 small 仍成功落入 t",
          os.path.isdir(os.path.join(base, "t", "small")))

    snap = outcome["snap"]
    check("并发总览最终拿到一致快照", snap["snapshot"]["consistent"] is True)
    by_name = {p["name"]: p for p in snap["projects"]}
    owners = {
        name: any(d["name"] == "pkg" for d in p["directories"])
        for name, p in by_name.items()
    }
    check("快照里 pkg 只归属于 s（回滚后的稳定盘面）",
          owners == {"s": True, "t": False, "u": False}, str(owners))
    for name, p in by_name.items():
        expected = account_tree(os.path.join(base, name))
        check(f"回滚后 {name} 快照用量与盘面一致 = {expected.usage_bytes}",
              p["usage_bytes"] == expected.usage_bytes,
              f"{p['usage_bytes']} != {expected.usage_bytes}")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="artifact-selftest-") as tmp:
        tests = [
            test_inode_dedup,
            test_cross_project_links,
            test_successful_handover_preserves_links,
            test_quota_rejection_keeps_source,
            test_name_conflict_keeps_source,
            test_shared_inode_delta,
            test_concurrent_large_and_small,
            test_race_same_source,
            test_unsafe_names,
            test_concurrent_modification_revalidation,
            test_overview_interleaved_with_one_handover,
            test_back_to_back_handovers_exhaust_refresh,
            test_rollback_and_inflight_visibility,
        ]
        for idx, fn in enumerate(tests):
            case_root = os.path.join(tmp, f"case{idx}")
            os.makedirs(case_root, exist_ok=True)
            fn(case_root)
    print(f"\n结果: {PASS} 通过, {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
