# 运行报告：S4-E2E-044 领域事件契约

生成时间：2026-12-07 20:40（UTC+08:00）。所有数字与输出均来自本机与测试服务器现场执行，原始日志在 `docs/checks/`。

## 1. 环境

| 项 | 值 |
| --- | --- |
| Python | 3.11.9 |
| 操作系统 | Windows-10-10.0.26300-SP0 |
| pytest | 8.4.2 |
| jsonschema | 4.26.0 |
| redis-py | 6.4.0 |
| Redis | 7.2.14（远程实例 db 5，经 `EVENT_BUS_REDIS_URL` 注入，口令不落盘） |
| 包安装方式 | 源码树 + `PYTHONPATH=src`（或 `pip install -e .`） |

## 2. 复现命令与实测结果

### 2.1 内存传输（离线可跑）

    python -m pytest -q

    ......................s....                                              [100%]
    SKIPPED [1] tests\test_end_to_end.py:33: 未设置 EVENT_BUS_REDIS_URL，跳过真实 Redis 复跑
    26 passed, 1 skipped in 0.25s

### 2.2 真实 Redis Stream

    $env:EVENT_BUS_REDIS_URL='redis://:口令@主机:6379/5'
    python -m pytest -q

    ....................................                                     [100%]
    36 passed in 18.37s

### 2.3 端到端演示（写入真实 Stream，并生成 AC 状态日志）

    $env:PYTHONPATH='src'
    python -m member_space_events.demo --prefix mse:demo:redis --ac-log docs/checks/ac-states.log

    backend=redis 7.2.14 prefix=mse:demo:redis
    == 1. 生产方：业务动作 → 事件总线 ==
    [ok] contract.signed          event_id=62236428 stream_id=1796647208820-0 schema=pass
    [ok] lead.assigned            event_id=... stream_id=1796647208860-0 schema=pass
    [ok] lead.recycled            event_id=... stream_id=1796647208899-0 schema=pass
    [ok] quote.approved           event_id=... stream_id=1796647208941-0 schema=pass
    [ok] room.status_changed      event_id=... stream_id=1796647208984-0 schema=pass
    [ok] demand.published         event_id=... stream_id=1796647209026-0 schema=pass
    [ok] certification.approved   event_id=56714903 stream_id=1796647208855-0 schema=pass
    stream_len=7 types_match=True
    == 2. 消费方：签约事件被 3 个消费者各处理一次 ==
    consumer=sop-dispatch   contract.signed_handled=1 records=7 pending=0
    consumer=room-status    contract.signed_handled=1 records=7 pending=0
    consumer=payment-plan   contract.signed_handled=1 records=7 pending=0
    == 3. 未知字段：v1 消费者忽略并登记 ==
    consumer=sop-dispatch   status=handled ignored_fields=['payload.crm_ref', 'payload.legacy_code', 'source_system', 'trace_id']
    consumer=room-status    status=handled ignored_fields=['payload.crm_ref', 'payload.legacy_code', 'source_system', 'trace_id']
    consumer=payment-plan   status=handled ignored_fields=['payload.crm_ref', 'payload.legacy_code', 'source_system', 'trace_id']
    == 4. 死信：缺少 org_id 的事件不阻塞后续事件 ==
    dead_lettered=3 reason=envelope: 'org_id' is a required property
    dlq_len=3 dlq_reason=envelope: 'org_id' is a required property
    follow_up_event=9cd99ac3 consumer_status={'sop-dispatch': ['handled'], 'room-status': ['handled'], 'payment-plan': ['handled']}
    pending_total=0 dlq_total=3

完整输出见 `docs/checks/demo-redis.log`；AC 状态行见 `docs/checks/ac-states.log`（机器可读的 `AC=1..4` 行）。

## 3. 逐条 AC 复现

| AC | 入口 | 操作 | 预期 | 实测 |
| --- | --- | --- | --- | --- |
| 1. 7 类事件各有 schema 与生产方用例，全部通过 | `tests/test_contracts.py`、`tests/test_producers.py`、demo | 依次调用 6 个业务服务触发 7 类事件；逐个从 Stream 读回并用契约校验 | 7/7 通过，类型集合与契约一致 | `stream_len=7 types_match=True`，7 行 `schema=pass`；pytest 中 7 个样例参数化用例全过 |
| 2. contract.signed 被 3 个消费者各处理 1 次 | `tests/test_consumers.py` 的 `test_contract_signed_handled_once_per_consumer`、demo 第 2 段 | 签约后让 sop-dispatch / room-status / payment-plan 各自 `drain()`，按 event_id 过滤处理记录 | 每个消费者恰有 1 条 `status=handled` 记录 | 三个消费者均 `contract.signed_handled=1`，records=7，pending=0；AC 日志 `measured="{'sop-dispatch': 1, 'room-status': 1, 'payment-plan': 1}"` |
| 3. 带未知字段的事件被正常处理 | `tests/test_consumers.py` 的 `test_unknown_fields_are_ignored_and_logged`、demo 第 3 段 | 发布样例 08（顶层 trace_id/source_system、payload 内 legacy_code/crm_ref 均未声明） | 不报错、正常处理，并登记忽略的字段 | 3 个消费者 `status=handled`，`ignored_fields` 均为 4 个字段；处理结果仍含 `sop_id` / `installments` |
| 4. 缺少 org_id 的事件进死信、原因非空、后续事件照常处理 | `tests/test_consumers.py` 的 `test_missing_org_id_goes_to_dead_letter_and_next_event_survives`、demo 第 4 段 | 回放样例 09（删掉 org_id），随后再发一条合法签约事件 | 3 个消费者各留 1 条死信（consumer 字段可区分），reason 含缺失字段；后续事件仍被处理、pending 归零 | `dead_lettered=3 dlq_len=3`，reason=`envelope: 'org_id' is a required property`；后续事件三消费者均 `handled`，`pending_total=0` |

死信记录字段：`event_id`、`event_type`、`consumer`、`reason`、`raw`（原始报文，便于回放）、`source_id`（原 Stream 消息 ID）、`failed_at`。

## 4. Redis 侧观测（只读快照，`docs/checks/redis-state.log`）

    redis_version 7.2.14
    stream_len 10
    dlq_len 3
    groups [{"name": "payment-plan", ..., "pending": 0, "entries-read": 10, "lag": 0},
            {"name": "room-status",  ..., "pending": 0, "entries-read": 10, "lag": 0},
            {"name": "sop-dispatch", ..., "pending": 0, "entries-read": 10, "lag": 0}]
    records mse:demo:redis:records:payment-plan count 9
    records mse:demo:redis:records:room-status count 9
    records mse:demo:redis:records:sop-dispatch count 9

10 条消息 = 7 类合法事件 + 1 条未知字段样例 + 1 条缺 org_id 死信源 + 1 条后续签约事件；死信不写入处理记录（9 = 10 − 1），三个组 `lag`/`pending` 均为 0。

## 5. 边界与未覆盖

- S3-SOP、S3-SALES、S4-FIN 的写库动作是内存桩，真实对接点见 README 第 5 节。
- `lead.assigned`、`lead.recycled` 只有生产方与契约，未配消费者（需求只要求 3 个消费者）。
- 未接入 PostgreSQL；本单验收范围是事件契约与消息链路。
- 样例事件中的机构、会员、合同 ID 全部为虚构 UUID，无真实企业或个人信息。
