"""Shared artifact volume storage layer.

Design rules
------------
* Every artifact project lives under ``$ARTIFACT_ROOT/projects/<name>`` on one
  data volume, so handing a directory over is a same-filesystem ``rename(2)``
  and existing hard links are preserved.
* Project usage is the sum of ``st_size`` of the distinct
  ``(st_dev, st_ino)`` pairs reachable inside the project. A hard-linked inode
  is therefore billed exactly once per project, regardless of how many links
  to it exist in that project.
* Every mutating operation (a handover commit, including its rollback) runs
  inside one global commit section and bumps a monotonic *disk epoch* when it
  finishes. The long accounting walks hold no lock, so a small handover can
  commit while another, large directory is still being accounted.
* A refresh never holds a lock while walking the disk. It records the epoch
  before and after its single full walk of the volume; a response is only
  returned when the two epochs match and no commit was in flight, which proves
  the whole response (directory ownership plus every project's inode-deduped
  usage) was derived from one stable, complete view of the disk. Otherwise the
  refresh retries; after a bounded number of unsuccessful attempts the caller
  keeps its last good overview and is told to retry.
* A handover that has started changing the disk (rename committed, or rename
  followed by a rollback) keeps ``_commit_in_progress`` set until the disk is
  stable again, so a refresh can only ever observe the pre-handover state or
  the post-handover / rolled-back state - never a half-moved tree.

Concurrency scope: the only mutator of this volume is this service, so the
in-process commit lock and epoch are the authority. The single gunicorn worker
keeps that authority inside one process while its threads provide real
concurrency.
"""

from __future__ import annotations

import json
import os
import stat
import threading
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional


# Maximum number of full-volume refresh attempts before giving up. Requirement
# from the handover console: one handover during a refresh must still yield the
# complete result, while a storm of back-to-back handovers may return "retry".
MAX_OVERVIEW_ATTEMPTS = 6


class HandoverError(Exception):
    """Raised when a handover is rejected or cannot be completed safely."""

    def __init__(self, code: str, message: str, details: Optional[dict] = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


class OverviewUnavailable(Exception):
    """Raised when no consistent full-volume snapshot could be captured.

    The disk kept changing (handovers committing back-to-back) for every
    bounded attempt. Callers should keep their last good overview and prompt
    the user to retry.
    """

    def __init__(self, message: str, details: Optional[dict] = None):
        super().__init__(message)
        self.code = "overview_unavailable"
        self.message = message
        self.details = details or {}


@dataclass(frozen=True)
class TreeAccount:
    """Result of walking a directory tree."""

    inodes: dict  # {(st_dev, st_ino): logical size in bytes}
    file_entries: int  # number of regular file entries (links counted)

    @property
    def usage_bytes(self) -> int:
        return sum(self.inodes.values())

    @property
    def unique_inodes(self) -> int:
        return len(self.inodes)


@dataclass
class ProjectScan:
    """One consistent scan of a project tree.

    The project-level account and every sub-directory account are produced by
    the *same* walk, so the numbers in an overview response always describe a
    single point in time instead of N+1 independent walks.
    """

    name: str
    account: TreeAccount
    directories: dict = field(default_factory=dict)  # name -> TreeAccount

    def as_detail(self, quota: Optional[int]) -> dict:
        usage = self.account.usage_bytes
        return {
            "name": self.name,
            "quota_bytes": quota,
            "usage_bytes": usage,
            "available_bytes": quota - usage if quota is not None else None,
            "unique_inodes": self.account.unique_inodes,
            "file_entries": self.account.file_entries,
            "directories": [
                {
                    "name": name,
                    "usage_bytes": sub.usage_bytes,
                    "file_entries": sub.file_entries,
                    "unique_inodes": sub.unique_inodes,
                }
                for name, sub in sorted(self.directories.items())
            ],
        }


def _walk_regular_files(root: str, per_file: Optional[Callable] = None):
    """Yield (dev, ino, size, path) for regular files only.

    Symlinks (to files or directories) are deliberately skipped: they do not
    own bytes on this volume and must not influence accounting. ``per_file``,
    when given, is invoked with the file path during the walk (test hook for
    simulating concurrent changes to a directory being accounted).
    """
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        for name in filenames:
            path = os.path.join(dirpath, name)
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                continue
            if stat.S_ISREG(st.st_mode):
                if per_file is not None:
                    per_file(path)
                yield st.st_dev, st.st_ino, st.st_size, path


def account_tree(root: str, per_file: Optional[Callable] = None) -> TreeAccount:
    """Account a tree, charging every inode only once."""
    inodes: dict = {}
    entries = 0
    if not os.path.isdir(root):
        return TreeAccount(inodes, entries)
    for dev, ino, size, _path in _walk_regular_files(root, per_file):
        entries += 1
        key = (dev, ino)
        # Same inode always has the same size; first occurrence wins.
        if key not in inodes:
            inodes[key] = size
    return TreeAccount(inodes, entries)


def safe_component(name: str) -> str:
    """Reject anything that is not a single, safe path component."""
    if not name or not isinstance(name, str):
        raise HandoverError("invalid_name", "目录名不能为空")
    if name in (".", "..") or "/" in name or "\x00" in name or name != os.path.basename(name):
        raise HandoverError("invalid_name", f"非法目录名: {name!r}")
    return name


def _is_real_dir(path: str) -> bool:
    """True only for a real directory (not a symlink)."""
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return False
    return stat.S_ISDIR(st.st_mode)


class Store:
    """Facade over the artifact volume."""

    def __init__(self, root: str, quota_file: Optional[str] = None):
        self.root = os.path.abspath(root)
        self.projects_root = os.path.join(self.root, "projects")
        self.quota_file = quota_file or os.path.join(self.root, "config", "quotas.json")
        self._events: deque = deque(maxlen=100)
        self._events_lock = threading.Lock()

        # -- Mutation/refresh concurrency control -----------------------------
        # The commit lock serialises the short disk-mutating sections; it is
        # never held during an accounting walk. ``_disk_epoch`` is bumped
        # exactly once per completed mutating commit (including a rolled-back
        # one). ``_commit_in_progress`` is True from the moment a commit may
        # start moving the tree until the disk is stable again, so a concurrent
        # refresh cannot mistake an intermediate state for a stable one.
        self._commit_lock = threading.Lock()
        self._epoch_lock = threading.Lock()
        self._disk_epoch = 0
        self._commit_in_progress = False
        # Stats/observability for tests and diagnostics.
        self.overview_attempts = 0

        # Test/extension hooks:
        #   accounting_callback: invoked once before a handover walk starts;
        #   per_file_callback:   invoked with each file path *during* a handover
        #                        walk, e.g. to simulate concurrent tree
        #                        mutations;
        #   overview_project_callback:
        #                        invoked with each project name during an
        #                        overview walk, e.g. to interleave handovers;
        #   post_rename_callback:
        #                        invoked immediately after the handover rename,
        #                        while the commit is still in flight, e.g. to
        #                        force the verification/rollback branch.
        self.accounting_callback: Optional[Callable[[str], None]] = None
        self.per_file_callback: Optional[Callable[[str], None]] = None
        self.overview_project_callback: Optional[Callable[[str], None]] = None
        self.post_rename_callback: Optional[Callable[[dict], None]] = None
        self.quotas = self._load_quotas()

    # ------------------------------------------------------------------ setup
    def _load_quotas(self) -> dict:
        try:
            with open(self.quota_file, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            return {str(k): int(v) for k, v in data.items()}
        except FileNotFoundError:
            return {}

    def _project_path(self, project: str) -> str:
        safe_component(project)
        path = os.path.join(self.projects_root, project)
        if not _is_real_dir(path):
            raise HandoverError("unknown_project", f"项目不存在: {project}")
        return path

    # ------------------------------------------------------------- epoch state
    @contextmanager
    def _commit_section(self):
        """Serialise disk mutations and mark the whole section as unstable.

        The epoch is advanced on every section exit, including rejections that
        never touched the disk: a rejection leaves the disk content unchanged,
        so a refresh that restarts because of the bump still builds the same
        picture - the only cost is one extra attempt. Keeping the rule
        unconditional also means a rename-plus-rollback (the disk changed and
        was restored inside this very section) is always published as one new,
        stable state rather than as the intermediate half-moved tree.
        """
        with self._commit_lock:
            with self._epoch_lock:
                self._commit_in_progress = True
            try:
                yield
            finally:
                with self._epoch_lock:
                    self._disk_epoch += 1
                    self._commit_in_progress = False

    def _stable_state(self) -> tuple[int, bool]:
        with self._epoch_lock:
            return self._disk_epoch, self._commit_in_progress

    # ------------------------------------------------------------------ reads
    def list_projects(self) -> list[str]:
        if not os.path.isdir(self.projects_root):
            return []
        return sorted(
            name
            for name in os.listdir(self.projects_root)
            if _is_real_dir(os.path.join(self.projects_root, name))
        )

    def _scan_project(self, project: str, path: str) -> ProjectScan:
        """Walk a project once, collecting the total and per-directory accounts."""
        total_inodes: dict = {}
        total_entries = 0
        sub_inodes: dict[str, dict] = {}
        sub_entries: dict[str, int] = {}
        root_prefix = path.rstrip(os.sep) + os.sep

        for dev, ino, size, file_path in _walk_regular_files(path):
            total_entries += 1
            key = (dev, ino)
            if key not in total_inodes:
                total_inodes[key] = size

            rel = file_path[len(root_prefix):] if file_path.startswith(root_prefix) else file_path
            top = rel.split(os.sep, 1)[0]
            bucket = sub_inodes.get(top)
            if bucket is None:
                bucket = {}
                sub_inodes[top] = bucket
                sub_entries[top] = 0
            sub_entries[top] += 1
            if key not in bucket:
                bucket[key] = size

        # Every real sub-directory is reported, even empty ones (no regular
        # files -> a zeroed account); regular files placed directly under the
        # project root contribute to the project total but have no card.
        directories = {}
        try:
            names = os.listdir(path)
        except FileNotFoundError:
            names = []
        for name in sorted(names):
            if _is_real_dir(os.path.join(path, name)):
                directories[name] = TreeAccount(
                    sub_inodes.get(name, {}), sub_entries.get(name, 0)
                )

        return ProjectScan(
            name=project,
            account=TreeAccount(total_inodes, total_entries),
            directories=directories,
        )

    def project_detail(self, project: str) -> dict:
        """Account one project, retrying until its own view is stable."""
        path = self._project_path(project)
        attempts = 0
        while True:
            attempts += 1
            epoch_before, busy_before = self._stable_state()
            if busy_before:
                self._wait_for_commit(attempts)
                continue
            scan = self._scan_project(project, path)
            epoch_after, busy_after = self._stable_state()
            if not busy_after and epoch_before == epoch_after:
                return scan.as_detail(self.quotas.get(project))
            if attempts >= MAX_OVERVIEW_ATTEMPTS:
                raise OverviewUnavailable(
                    "项目用量正在被连续移交修改，暂时无法取得一致结果，请稍后重试",
                    {"project": project, "attempts": attempts},
                )

    def overview(self) -> dict:
        """Refresh all projects from disk, returning one consistent snapshot.

        Every successful response is derived from a single full-volume walk
        with an identical epoch before and after. Raises
        :class:`OverviewUnavailable` when the disk never stays stable long
        enough (back-to-back handovers); the caller then keeps its last good
        overview.
        """
        for attempt in range(1, MAX_OVERVIEW_ATTEMPTS + 1):
            self.overview_attempts += 1
            epoch_before, busy_before = self._stable_state()
            if busy_before:
                self._wait_for_commit(attempt)
                continue

            projects: list[dict] = []
            consistent = True
            for name in self.list_projects():
                path = os.path.join(self.projects_root, name)
                # A project that vanished mid-walk (only possible via an
                # external mutator, which is out of scope) is simply skipped.
                if not _is_real_dir(path):
                    continue
                scan = self._scan_project(name, path)
                if self.overview_project_callback is not None:
                    self.overview_project_callback(name)
                projects.append(scan.as_detail(self.quotas.get(name)))

                epoch_now, busy_now = self._stable_state()
                if busy_now or epoch_now != epoch_before:
                    # A handover committed while the walk was in progress:
                    # discard everything and restart from a fresh full view.
                    consistent = False
                    break

            if consistent:
                epoch_after, busy_after = self._stable_state()
                if not busy_after and epoch_after == epoch_before:
                    return {
                        "projects": projects,
                        "snapshot": {
                            "epoch": epoch_after,
                            "consistent": True,
                            "attempts": attempt,
                        },
                    }

        raise OverviewUnavailable(
            "盘面正在被连续移交修改，暂时无法取得一致的总览结果，请稍后重试",
            {"attempts": MAX_OVERVIEW_ATTEMPTS},
        )

    @staticmethod
    def _wait_for_commit(attempt: int) -> None:
        # Short bounded back-off while a commit section is in flight. Sections
        # are short (a rename plus verification walks), so this never blocks a
        # refresh for long.
        time.sleep(min(0.05 * attempt, 0.4))

    def events(self) -> list[dict]:
        with self._events_lock:
            return list(self._events)

    def _record(self, event: dict) -> None:
        event.setdefault(
            "timestamp",
            datetime.now(timezone.utc).isoformat(timespec="seconds"),
        )
        with self._events_lock:
            event["id"] = len(self._events) + 1
            self._events.append(event)

    # ---------------------------------------------------------------- handover
    def handover(self, source: str, target: str, directory: str) -> dict:
        """Move artifact ``directory`` from ``source`` project to ``target``.

        On failure (quota, name conflict, vanished source) the source directory
        is left untouched in the source project. A failure discovered after the
        rename is rolled back inside the same commit section, so concurrent
        readers only ever see the pre-handover or the final stable state.
        """
        safe_component(source)
        safe_component(target)
        safe_component(directory)
        if source == target:
            raise HandoverError(
                "invalid_handover", "接手项目必须与来源项目不同"
            )

        src_root = self._project_path(source)
        dst_root = self._project_path(target)
        src_dir = os.path.join(src_root, directory)
        dst_dir = os.path.join(dst_root, directory)
        if not _is_real_dir(src_dir):
            raise HandoverError(
                "directory_not_found",
                f"来源项目中不存在目录: {directory}",
            )

        # Phase 1: the potentially long accounting walk. No locks are held
        # here, so other handovers can commit while this walk is running.
        if self.accounting_callback is not None:
            self.accounting_callback(src_dir)
        planned = account_tree(src_dir, self.per_file_callback)

        # Phase 2: short, serialised commit section. Every disk change made
        # here (rename, possible rollback) is invisible to a refresh as a
        # stable state until the section completes and the epoch advances.
        with self._commit_section():
            # Revalidate against commit-time state, not accounting-time.
            if not _is_real_dir(src_dir):
                err = HandoverError(
                    "directory_not_found",
                    f"目录在移交前已被移走: {directory}",
                )
                self._record_failure(source, target, directory, err)
                raise err

            current = account_tree(src_dir)
            revalidated = current.inodes != planned.inodes
            planned = current

            if os.path.lexists(dst_dir):
                err = HandoverError(
                    "name_conflict",
                    f"目标项目已存在同名目录: {directory}",
                    {"conflict_path": dst_dir},
                )
                self._record_failure(source, target, directory, err)
                raise err

            src_before = account_tree(src_root)
            dst_before = account_tree(dst_root)

            # Inodes the target already owns (possibly via hard links)
            # must not be billed again.
            union_inodes = dict(dst_before.inodes)
            shared_keys = set(union_inodes).intersection(planned.inodes)
            shared_bytes = sum(planned.inodes[k] for k in shared_keys)
            union_inodes.update(planned.inodes)
            projected_usage = sum(union_inodes.values())
            delta_bytes = projected_usage - dst_before.usage_bytes

            quota = self.quotas.get(target)
            if quota is not None and projected_usage > quota:
                err = HandoverError(
                    "quota_exceeded",
                    (
                        f"移交后 {target} 用量 {projected_usage} 字节 "
                        f"超过配额 {quota} 字节"
                    ),
                    {
                        "quota_bytes": quota,
                        "current_usage_bytes": dst_before.usage_bytes,
                        "projected_usage_bytes": projected_usage,
                        "delta_bytes": delta_bytes,
                    },
                )
                self._record_failure(source, target, directory, err)
                raise err

            # Same volume -> atomic rename, hard links survive intact.
            try:
                os.rename(src_dir, dst_dir)
            except OSError as exc:
                raise HandoverError(
                    "rename_failed",
                    f"目录移动失败: {exc}",
                ) from exc

            if self.post_rename_callback is not None:
                self.post_rename_callback(
                    {
                        "source": source,
                        "target": target,
                        "directory": directory,
                        "src_dir": src_dir,
                        "dst_dir": dst_dir,
                    }
                )

            # Verify the post-rename reality matches the prediction. Both the
            # rename and any rollback happen inside this one commit section, so
            # no refresh can observe the intermediate, half-moved state.
            dst_after = account_tree(dst_root)
            if dst_after.usage_bytes != projected_usage:
                try:
                    os.rename(dst_dir, src_dir)
                    rolled_back = True
                except OSError:
                    rolled_back = False
                err = HandoverError(
                    "verification_failed",
                    "移交后用量与核算结果不一致，已回滚"
                    if rolled_back
                    else "移交后用量异常且回滚失败，需要人工介入",
                    {
                        "rolled_back": rolled_back,
                        "expected_bytes": projected_usage,
                        "actual_bytes": dst_after.usage_bytes,
                    },
                )
                self._record_failure(source, target, directory, err)
                raise err

            src_after = account_tree(src_root)

        result = {
            "status": "ok",
            "from": source,
            "to": target,
            "directory": directory,
            "moved_path": dst_dir,
            "revalidated_at_commit": revalidated,
            "moved_file_entries": planned.file_entries,
            "moved_unique_inodes": planned.unique_inodes,
            "shared_inodes": len(shared_keys),
            "shared_bytes": shared_bytes,
            "delta_bytes": delta_bytes,
            "snapshot_epoch": self._disk_epoch,
            "before": {
                source: {"usage_bytes": src_before.usage_bytes},
                target: {"usage_bytes": dst_before.usage_bytes},
            },
            "after": {
                source: {"usage_bytes": src_after.usage_bytes},
                target: {"usage_bytes": dst_after.usage_bytes},
            },
        }
        self._record(
            {
                "type": "handover",
                "status": "success",
                "from": source,
                "to": target,
                "directory": directory,
                "delta_bytes": delta_bytes,
                "shared_bytes": shared_bytes,
                "epoch": self._disk_epoch,
            }
        )
        return result

    def _record_failure(
        self, source: str, target: str, directory: str, err: HandoverError
    ) -> None:
        self._record(
            {
                "type": "handover",
                "status": "failed",
                "from": source,
                "to": target,
                "directory": directory,
                "code": err.code,
                "message": err.message,
                "epoch": self._disk_epoch,
            }
        )
