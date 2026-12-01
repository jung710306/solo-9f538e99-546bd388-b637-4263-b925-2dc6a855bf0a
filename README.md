# ConfigMap 发版演练（目录挂载 vs subPath）

用 FastAPI 在本地模拟 Kubernetes ConfigMap 发版后两种挂载方式的行为差异，
用**真实 HTTP 样例进程**（非 mock）演示受控滚动换版。

## 语义映射

| K8s 行为 | 本地模拟 |
| --- | --- |
| ConfigMap 写到数据卷 | `DATA_DIR/configmap/` 每键一个文件，发版 = 临时文件 + rename 原子替换 |
| 目录挂载：发版后原进程读到新文件 | `dir-main` 组进程每次请求实时读目录，**不重建** |
| subPath：绑定挂载不随发版更新 | 进程启动时把键正文挂到内容寻址快照 blob，之后只读这份不可变正文 |
| subPath 每副本复制挂载、退出残留 | 同正文（含跨键）在盘上只存一份 blob、按引用计数共用；最后挂载者退出即删文件还额度 |
| 快照目录总字节上限 | `SNAPSHOT_QUOTA_BYTES`（UTF-8 正文字节计）；新正文放不下则等待，已有 blob 满额仍可复用 |
| subPath 只在所挂文件正文变更时重建 | 发版时按键正文哈希对比，没变就不重建该组 |
| Pod 重建 | 杀掉旧样例进程、起新样例进程（新 PID、新快照引用） |
| 就绪探针 / 未就绪不接单 | 样例进程 `/healthz`，控制器只把请求路由给 ready 进程 |
| maxSurge=1（全场） | 存活进程数（含等待就绪的候选）≤ 总期望副本 + 1 |
| 候选启动失败 | 注入 `FAIL_START`，进程非零退出；旧进程继续服务，名额释放后可重试 |

## 预置拓扑

| 组 | 挂载方式 | 所挂键 | 副本 |
| --- | --- | --- | --- |
| `dir-main` | 目录挂载 | 整个 configmap 目录 | 1（`DIR_REPLICAS` 可调） |
| `sub-single` | subPath | `greeting.txt` | 1 |
| `sub-pair` | subPath | `features.txt` | 2 |

## 运行

本地（Python 3.11+）：

```bash
pip install -r requirements.txt
DATA_DIR=./data SNAPSHOT_QUOTA_BYTES=4096 uvicorn app.controller:app --port 8000
# SNAPSHOT_QUOTA_BYTES 不设或为 0 表示不限制快照用量
```

Docker Compose（样例进程由控制器在容器内以子进程拉起，无需 docker-in-docker）：

```bash
docker compose up --build
# 启动时设置快照目录字节上限（按 UTF-8 正文字节计）；不设或为 0 表示不限
SNAPSHOT_QUOTA_BYTES=8192 docker compose up --build
```

打开 http://127.0.0.1:8000/docs 即可在 Swagger UI 里发版、查组、试发请求、查快照用量。

## subPath 快照配额与去重

- 快照落在 `DATA_DIR/snapshots/blobs/<哈希分片>/<sha1>`，**内容寻址**：正文相同即同一 blob，
  同组多副本、甚至不同键只要正文一致，盘上只存一份，靠引用计数（refs）共用，不重复计费。
- 用量只统计正文的 **UTF-8 字节数**；上限由环境变量 `SNAPSHOT_QUOTA_BYTES` 设定，compose 默认 4096。
- 新正文放不下时，组进入 `waiting_quota`：**不杀在服副本、不占名额、不起候选**，
  在服进程继续用旧快照接单；等别的组退出回收、腾出空间后引擎下一拍**自动续跑**，无需手动重试。
- 额度用满时，**已存在的 blob 仍可复用**（同正文新进程/补位不占新额度）。
- 进程实际退出后才释放引用；最后一个挂载者退出时删除 blob 文件并归还额度。
- blob 不可变，进程始终读取启动时挂载的那份正文（subPath 绑定挂载语义）。
- 目录挂载组 `dir-main` 不受快照配额影响，发版后原进程照常读到新配置。

## API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /configmap` | 当前版本与所有键正文 |
| `POST /configmap/publish` | 发版：改**现有键**的文本；可带 `delay_ready_seconds`（暂缓候选就绪）、`fail_start`（候选启动失败，一次性），并可用 `group_options` 按组覆盖 |
| `GET /groups` | 各组运行/就绪进程数、成员明细、全场名额占用（`extra ≤ 1`）、`quota_wait` 等待信息 |
| `POST /groups/{name}/call` | 向组内随机就绪进程发请求，返回实际接单进程（id/pid）和它实读的配置 |
| `POST /groups/{name}/retry` | 候选失败释放名额后立即重试（另有 6s 自动重试） |
| `GET /rollouts` | 各组换版状态；**所有副本实读值符合新版才报完成** |
| `GET /snapshots` | 快照上限/已用/剩余字节、每个 blob 的正文键与引用数、累计拒绝次数、`waiting_groups` 等空间的组 |
| `GET /events` | 调度事件流水（含快照复用、配额等待、blob 回收） |

## 换版调度规则（`app/controller.py` 引擎）

1. 每组始终 ≥1 个就绪进程：就绪数 ≥2 的组**先杀一个旧进程再开候选**（不占全场名额）；
   单副本组只能占用全场唯一的 +1 名额起候选，名额被占时 `waiting_slot`。
2. 候选未就绪不进路由；候选就绪后若超出期望副本，退役旧进程。
3. 候选启动失败：进程退出被收割、名额立即释放，旧进程继续服务，
   6s 后自动重试或手动 `POST /groups/{name}/retry`（fail 注入为一次性，重试即正常）。
4. 完成判定：组内无候选、无旧版进程，且**逐个调用 `/serve` 核对实读值**全部等于新版正文。
5. 快照配额：开候选前先预检新正文能否挂载；放不下且无法复用已有 blob 时进入 `waiting_quota`，
   保留全部在服副本接单，待其他组退出回收腾出空间后自动续跑（见上节）。

## 一键演练

```bash
python scripts/demo_interleaved.py        # 需控制器已在 8000 端口运行
```

- 场景A：两键同改，`sub-single` 候选暂缓 25s 占住名额 → `sub-pair` 先杀旧再开新，4.6s 换完两台；全程 `extra ≤ 1`、每组都有就绪进程接单；25s 后单副本组完成；`dir-main` PID 不变读到新文件。
- 场景B：单副本候选注入启动失败 → `retry_pending`、旧进程继续接单 → 手动重试后完成（`attempts=2`）。
- 场景C：只改 `features.txt` → `sub-single` 不重建；同文本再发版 → no-op；新增键 → 400。

快照配额专项自测（真实 HTTP 子进程，覆盖共享/等待/复用/回收/续跑）：

```bash
python -m unittest tests.test_snapshot_store     # 存储层纯标准库单测
python -m tests.e2e_quota                         # 端到端（离线环境见下）
```

## 已验证 / 待补

已验证（本机 Python 3.11，全部断言通过）：

- `tests.test_snapshot_store` 7 项单测：UTF-8 字节计量、同正文跨键一份 blob、
  配额阻断新正文但放行复用、最后引用释放才回收、不限额模式、`fits()` 不占位、视图结构。
- `tests.e2e_quota` 端到端 30+ 断言（真实控制器 + 真实样例 HTTP 进程）：
  快照共享、配额不足 `waiting_quota` 且在服副本接单、满额复用、
  腾出空间后自动续跑、退出回收 blob 还额度、目录组读新配置、`/docs` 与 `/snapshots` 可查。
- 原 `demo_interleaved.py` 三场景（交错换版/失败重试/正文未变不重建）在新存储下仍全过。

待补：

- 本环境无 docker、无 pip/网络，`Dockerfile`/`compose.yaml` 未实际构建运行；
  端到端测试通过 `tests/shims/` 下的最小 fastapi/uvicorn/httpx/pydantic 垫片运行
  （仅测试用、不进镜像）。首跑前请在有 Docker 的环境 `docker compose up --build` 复验。
- 控制器重启不恢复现场（会清理残留进程与快照重新拉起）；版本号持久化在 `DATA_DIR/version.txt`。
- 就绪进程意外退出有补位，但多进程同时宕机等极端情形未做精细处理。
- 无认证/TLS，仅限本地演练。
