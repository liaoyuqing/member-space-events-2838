# 会员空间平台 · v1 领域事件契约（生产 / 消费校验）

本仓库交付 S4-E2E-044：为会员空间平台 7 类跨模块领域事件建立 JSON Schema 契约，并提供生产方触发链路、3 个下游消费者、样例事件、死信与未知字段的端到端验证。

## 1. 目录

| 路径 | 作用 |
| --- | --- |
| `contracts/events/envelope.v1.schema.json` | 事件信封契约：7 个公共字段 + 允许新增字段 |
| `contracts/events/*.v1.schema.json` | 7 类事件各自的 payload 契约，`allOf` 引用信封 |
| `src/member_space_events/contracts.py` | 契约注册表：加载、校验、列出未声明字段 |
| `src/member_space_events/envelope.py` | 信封构造（event_id / occurred_at 缺省自动生成） |
| `src/member_space_events/transport.py` | 传输层：Redis Stream 实现 + 语义等价的内存实现 |
| `src/member_space_events/bus.py` | 发布前校验、消费组读取、ACK、死信 Stream |
| `src/member_space_events/records.py` | 处理记录（幂等领取 / 断言“各处理一次”） |
| `src/member_space_events/producers.py` | 6 个业务服务触发 7 类事件 |
| `src/member_space_events/consumers/` | SOP 派发、房态更新、回款计划 3 个消费者 |
| `samples/events/` | 10 个样例事件（7 合法 + 未知字段 + 缺 org_id + 类型错误） |
| `tests/` | 33 个用例函数；未配 Redis 时 32 passed + 1 skipped，配置后按后端参数化共 42 项通过 |
| `docs/checks/` | 实测日志：pytest、demo、AC 状态、Redis 状态快照 |
| `docs/evidence/` | 运行截图 |
| `docs/run-report.md` | 运行报告：命令、原始结果、AC 矩阵 |

## 2. 契约

信封字段固定 7 个：`event_id`、`event_type`、`version`、`occurred_at`、`org_id`、`site_id`、`payload`。`site_id` 允许为 `null`（集团级事件），`org_id` 必填。7 类事件：

| 事件类型 | 生产方动作 | payload 关键字段 | 订阅消费者 |
| --- | --- | --- | --- |
| `contract.signed` | 合同签署 | contract_id、member_id、term_months、amount_cents、signed_at | sop-dispatch、room-status、payment-plan |
| `lead.assigned` | 线索分派 | lead_id、assignee_id、score、sla_due_at | 无（样例与契约校验） |
| `lead.recycled` | 线索回收 | lead_id、reason_code、cooled_until | 无 |
| `quote.approved` | 报价审批通过 | quote_id、amount_cents、discount_bps | payment-plan |
| `room.status_changed` | 房态变更 | room_id、from_status、to_status | room-status |
| `demand.published` | 需求发布 | demand_id、category_code、budget_cents | sop-dispatch |
| `certification.approved` | 资质审核通过 | certification_id、certification_type、valid_to | sop-dispatch |

设计取舍：

- 信封 `additionalProperties: true`：上游加字段不算破坏契约，v1 消费者只登记不报错。
- 每个事件 schema 的 `$id` 为 `urn:mse:events:<type>:v1`，互相通过 `urn:mse:events:envelope:v1` 引用信封，避免复制字段定义。
- 金额一律整数分（`amount_cents`、`budget_cents`），时间一律带 `Z` 的 UTC RFC 3339 字符串。

死信入参防护（`bus.py`）：单条死信 raw 最多保留 64 KiB（`MAX_RAW_BYTES`），超出部分丢弃并写 `raw_truncated=true`、原始字节数 `raw_bytes` 与原始报文的 `raw_sha256`，仍可追溯；写入前递归把 password/passwd/token/secret/authorization/cookie/api_key 的值替换为 `***`，命中路径记入 `redacted_keys`；死信 Stream 用 `XADD MAXLEN ~ 1000` 近似裁剪；reason 等短字段限制 2048 字符，异常只保留“类型: 消息”短串，不写入异常对象。

## 3. 运行

要求 Python 3.11+。安装与测试：

    python -m venv .venv
    # Windows: .venv\Scripts\activate ；POSIX: source .venv/bin/activate
    pip install -e ".[dev]"
    python -m pytest -q

不装包也可以直接复跑（`pyproject.toml` 已为 pytest 配置 `pythonpath = ["src"]`；运行 demo 时设 `PYTHONPATH=src`）：

    python -m pytest -q
    PYTHONPATH=src python -m member_space_events.demo

接真实 Redis Stream（不设变量时自动用内存实现，便于离线复跑；下面以 bash 为例，PowerShell 用 `$env:EVENT_BUS_REDIS_URL='...'`）：

    export EVENT_BUS_REDIS_URL='redis://:口令@主机:6379/5'
    python -m pytest -q
    PYTHONPATH=src python -m member_space_events.demo --prefix mse:demo:redis --ac-log docs/checks/ac-states.log

口令只从环境变量读取，仓库与日志中不出现任何凭据。Redis 需 5.0 以上（Streams）。

## 4. 测试与实测

| 命令 | 结果 |
| --- | --- |
| `python -m pytest -q`（内存传输） | 32 passed, 1 skipped, 0.32s（跳过真实 Redis 用例） |
| 设 `EVENT_BUS_REDIS_URL` 后同一套用例 | 42 passed, 17.54s（Redis 7.2.14） |
| `python -m member_space_events.demo --prefix mse:demo:redis` | 7 事件入流、3 消费者各处理 1 次、未知字段 4 个被忽略、死信 3 条、后续事件照常处理、pending=0 |

原始输出见 `docs/checks/pytest-memory.log`、`docs/checks/pytest-redis.log`、`docs/checks/demo-redis.log`、`docs/checks/redis-state.log`。

## 5. 与外部模块的对接点（本仓库用内存桩）

| 真实系统 | 本仓库桩位置 | 替换方式 |
| --- | --- | --- |
| S3-SOP 流程引擎 | `consumers/sop_dispatch.py` 的 `handle` | 调 SOP 引擎建流程，保留返回的 `sop_id/template` 字段 |
| 房态表 / 预订服务 | `consumers/room_status.py` 的 `_hold_room`、`_apply_transition` | 换成 UPDATE 房态表，流转表 `ALLOWED_TRANSITIONS` 保留为校验 |
| S4-FIN 回款计划 | `consumers/payment_plan.py` 的 `build_installments` | 落库回款计划表，金额仍用分 |
| S3-SALES 线索 / 报价 | `producers.py` 的 `LeadService`、`QuoteService` | 替换为真实写库后调用 `emit`，事件契约不变 |

消费者 `handle` 返回的 dict 会写入处理记录，接真实系统时保持同一返回结构即可继续用现有断言。

## 6. 证据

- `docs/run-report.md`：环境、命令、原始输出、逐条 AC 复现。
- `docs/checks/*.log`：现场日志。
- `docs/evidence/ac-matrix.png`、`docs/evidence/redis-state.png`：AC 矩阵与 Redis 观测截图。