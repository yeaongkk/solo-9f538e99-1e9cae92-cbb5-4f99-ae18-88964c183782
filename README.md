# 共享制品盘 · 目录移交台

同一数据卷上的多个制品项目通过**硬链接**共用文件。本服务提供 Flask 网页，
查看各项目配额/用量，并把制品目录在项目之间移交。

## 计费模型

- 项目用量 = 项目目录下所有可达**常规文件**按 `(st_dev, st_ino)` 去重后的
  `st_size` 之和。同一 inode 在一个项目内无论有多少个硬链接，只计一次逻辑字节。
- 跨项目的硬链接各自独立计费（两个项目都看得到这份文件），但磁盘只占一份。
- 符号链接不计入（不拥有本卷字节）。

## 移交与刷新的一致性

1. **核算阶段不持锁**：遍历来源目录统计 inode/字节，期间其他项目（甚至同一目标
   项目）的小目录移交可以正常完成；总览遍历同样不持任何锁，不会阻塞移交。
2. **提交阶段**是一个全局串行的短临界区（`_commit_lock`），并按**提交时的实际
   状态**重新核算：
   - 目标已存在同名目录 → `name_conflict`，原目录留在来源项目；
   - 移交后预计用量 > 目标配额 → `quota_exceeded`，原目录留在来源项目；
   - 目标已持有的 inode（硬链接共享）自动从增量中剔除（`shared_bytes`）。
3. 检查通过后用同卷 `rename(2)` 移动目录——硬链接全部保留；移动后再次独立遍历
   目标项目，与预计值核对，不一致则**在同一个提交临界区内回滚**。
4. **盘面纪元（epoch）+ 进行中标记**保证刷新一致性：
   - 每次提交临界区结束都会把单调递增的 `_disk_epoch` 加一；临界区从开始到
     磁盘重新稳定为止 `_commit_in_progress` 恒为真，rename 与回滚都包在其中，
     因此刷新只可能读到移交前或回滚完成后的稳定盘面，永远读不到“搬了一半”的
     中间态。
   - 刷新（网页总览与 `GET /api/projects`）先记录纪元，再对全盘做**一次完整
     遍历**（每个项目只走一遍，项目总量与各子目录用量同源于这一遍），结束时
     校验纪元未变且无提交进行中。校验通过才返回——响应里的目录归属与各项目
     按 inode 去重的用量保证来自同一个完整盘面；否则丢弃结果整轮重试。
   - 一次刷新期间只碰上一次移交时，重试后盘面即稳定，必然拿到完整结果。
   - 移交接连发生、`MAX_OVERVIEW_ATTEMPTS`（6）轮内始终拿不到一致盘面时，
     接口返回 **HTTP 503 `overview_unavailable`**；网页保留上一次成功的总览，
     顶部显示黄色提示条与“重试刷新总览”按钮，不覆盖旧数据。
5. 并发范围限定为**经由本服务执行的移交**：单 gunicorn worker 进程内的锁与纪元
   即权威状态，线程提供真实并发；卷上不存在服务之外的写入方。

## 快速启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

- 命名卷 `artifact-data` 挂载到容器 `/data`，三个样例项目和它们共享的硬链接
  都在这一个卷上，保证移交是同文件系统 rename。
- 容器启动时 `entrypoint.sh` 幂等执行 `scripts/init_data.py` 预置样例数据，
  然后用 gunicorn（1 worker / 8 线程）启动服务。单进程保证进程内锁即为权威锁，
  线程提供真实并发。

样例项目（配额可在 `scripts/init_data.py` 调整，写入 `/data/config/quotas.json`）：

| 项目 | 配额 | 预置内容 |
| --- | --- | --- |
| project-a | 8 MiB | blueprints/、shared-assets/（logo、font） |
| project-b | 6 MiB | builds/、shared-assets/（与 a 共享 logo/font 的硬链接） |
| project-c | 3 MiB | releases/（含指向同一 logo inode 的第三个硬链接） |

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 移交台页面 |
| GET | `/api/projects` | 全部项目的配额、用量、目录清单；返回体额外含 `snapshot`（`epoch` / `consistent` / `attempts`），成功响应保证来自单一稳定盘面 |
| POST | `/api/handover` | 入参 `{source,target,directory}`，执行移交；成功体含 `snapshot_epoch` |
| GET | `/api/events` | 最近 100 条移交事件（成功/失败，均带 `epoch`） |

失败返回 HTTP 400/409，JSON 含 `code`（`quota_exceeded` / `name_conflict` /
`directory_not_found` / `invalid_name` / `unknown_project` 等）。盘面在多次重试
内一直被移交改写、无法取得一致快照时返回 **HTTP 503**，`code` 为
`overview_unavailable`，调用方应保留上次成功结果并提示重试。

## 自测

```bash
# 容器内（推荐，等价于 Compose 环境）
docker compose run --rm artifact-console python /app/scripts/selftest.py

# 或本地（仅需 Python 3.11，自测只用标准库）
python scripts/selftest.py
```

自测使用独立临时目录，不触碰演示数据，覆盖：inode 去重、跨项目硬链接、
rename 后硬链接保留、超额/重名拒绝且来源不动、共享 inode 增量剔除、
大目录核算期间小目录并发先入同一目标、同来源竞争一成一败、非法路径拒绝、
**刷新与一次移交交错仍返回单一纪元完整快照**、**连续移交耗尽重试触发
`overview_unavailable` 且盘面无损**、**验证失败回滚期间刷新只见稳定盘面且
小移交不被总览阻塞**。

## 目录结构

```
app/storage.py            存储层：单遍遍历计费、盘面纪元/提交临界区、移交与回滚
app/web.py                Flask API（含 503 overview_unavailable）
app/templates/index.html  移交台页面（原生 JS）
scripts/init_data.py      幂等预置三个样例项目与硬链接
scripts/selftest.py       自测套件
Dockerfile / docker-compose.yml / entrypoint.sh
```
