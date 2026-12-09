# message-broker-transaction-marker-validator

事务 producer 在数据写入后、commit/abort marker 到达前发生真实连接中断时，broker 必须保证：

- 未完成事务的数据对 `read_committed` 消费者零泄漏；
- 每个 offset 只映射到一个最终事务结果；
- 重复 marker / 重复提交不会重复追加 offset 或重复发布；
- 超时恢复在 10 秒内补出唯一 abort marker，消费组快速追平；
- 多消费组、竞争分区分配和多 producer 并发下结果一致；
- broker 只把必要活跃状态放在内存，日志和事务权威状态落在 SQLite。

本项目使用 Python 3.8+ 标准库实现。旧的确定性事件模拟层继续保留；新增的
`protocol/storage/engine/server/client/acceptance` 层使用真实 `127.0.0.1`
TCP 连接、长度前缀 JSON 帧、SQLite 持久化和真实 RST 中断来验收上述行为。
它不是外部 Kafka 集群，但连接、线程、socket reset、消费组 offset 和恢复都是
本地真实运行的。

## 运行方式

```bash
# 全部单元/集成测试（19 个）
python3 -m unittest discover -s tests -v

# 旧事件模拟层端到端演示，生成 artifacts/demo_state.json
python3 demo.py

# 真实 TCP + SQLite 的十项验收，写入标准报告
python3 -m txn_broker.acceptance --profile quick \
  --report artifacts/transaction-acceptance-report.json

# 等价的一键检查
./run_checks.sh
```

也可以指定独立数据目录：

```bash
python3 -m txn_broker.acceptance --profile quick \
  --data-dir /tmp/txn-marker-acceptance-manual \
  --report /tmp/txn-acceptance.json
```

`full` profile 会把压力负载扩大为 8 个 producer 线程、每个线程 4 个事务、
每个事务 80 条消息；quick profile 与题目中的规模一致：4 个 producer、
12 个事务、480 条压力消息，外加故障场景和幂等 marker 场景。

## 目录结构

```text
txn_broker/
  model.py             # 旧事件模拟层的数据模型与状态常量
  broker.py            # begin/data/commit/abort/restart/recover 事件引擎
  persistence.py       # JSON 原子快照
  visibility.py       # LSO、VISIBLE/INVISIBLE/BLOCKED 报告
  errors.py            # 统一 BrokerError / 错误码
  protocol.py          # 4 字节长度前缀 + UTF-8 JSON 帧
  storage.py           # SQLite 权威日志、事务、消费 offset、socket 事件
  engine.py            # 锁内状态机、LSO 可见性、幂等 marker、超时恢复
  server.py            # ThreadingTCPServer 与连接生命周期统计
  client.py            # BrokerClient、RST reset、ConsumerWorker
  acceptance.py        # 十项端到端验收与 JSON 报告
tests/
  test_transaction_broker.py  # 旧事件模拟层 14 个测试
  test_wire_broker.py         # 真实 TCP/SQLite 层 5 个测试
demo.py                       # 旧事件模拟层演示
run_checks.sh                 # 测试 + demo + 验收
```

## Wire 协议

每个 TCP 帧由 4 字节大端长度和 JSON UTF-8 payload 组成。请求格式：

```json
{"request_id": "uuid", "op": "write", "params": {}}
```

成功响应：

```json
{"request_id": "uuid", "ok": true, "result": {}}
```

失败响应：

```json
{"request_id": "uuid", "ok": false, "error": {"code": "transaction_finalized", "message": "..."}}
```

主要操作：

| op | 作用 |
| --- | --- |
| `create_topic` | 创建 topic 和固定数量分区 |
| `begin` | 按 `(producer_id, txn_id, epoch)` 创建唯一 transaction generation |
| `write` | 向分区追加 `DATA` 记录并分配连续 offset |
| `commit` / `abort` | 在锁内追加该 generation 在各分区的唯一结束 marker |
| `recover` | 管理端立即恢复所有 ONGOING 事务为 ABORT |
| `poll` | 按 group/partition/offset 读取 `read_committed` 数据和下一个 offset |
| `commit_offsets` | 持久化消费组 offset |
| `group_offsets` / `stats` / `ping` | 诊断和监控 |

## 一致性设计

### 唯一最终结果

每次 `begin` 都生成全局唯一 `generation`。即使同一个 `transactional.id`
在更高 epoch 后复用，旧 generation 的数据、marker 和终态也不会与新
generation 混淆。所有日志记录都引用 `generation`。

事务状态转换在 `TransactionEngine.lock` 内完成：

- ONGOING → COMMITTED：只能由有效 epoch 的 commit 触发；
- ONGOING → ABORTED：只能由有效 abort 或协调者超时/管理恢复触发；
- 已终态事务收到相同结果的重试时，返回已有 marker 和 `idempotent=true`，
  不追加新 offset；
- 已 ABORTED 后迟到的 commit、或已 COMMITTED 后迟到的 abort，返回
  `transaction_finalized`，不写 marker。

因此 commit 与超时恢复竞争时，锁内状态转换保证只有一个结果生效。

### Offset 可见性

分区 LSO 是该分区所有 ONGOING generation 的首条 `DATA` offset 的最小值；
没有 ONGOING 事务时 LSO 等于日志末尾。`poll` 只扫描当前消费 offset 到
LSO 之间的记录，并仅返回状态为 COMMITTED 的 `DATA`：

- ONGOING 数据位于 LSO 之后，被阻断；
- ABORTED 数据被过滤；
- `COMMIT_MARKER` / `ABORT_MARKER` 永远不作为业务消息返回；
- 扫描过的 abort 数据和 marker 会推动消费者的 `next_offset`，避免重复扫描。

这使消费者不可能越过未完成事务读取其数据；恢复后 abort marker 释放 LSO，
各消费组快速跳过已中止记录并继续。

### 真实断连与恢复时序

验收中的故障 producer 写完 4 条数据（partition 0 三条、partition 1 一条）
并收到 offset ack 后，调用 `BrokerClient.reset()`：设置
`SO_LINGER(1, 0)` 后关闭 socket，使 loopback 连接发送真实 RST。
服务器在连接处理中记录 `reset`/`closed` 事件。

后台 reaper 每 20ms 扫描一次；quick profile 的空闲恢复阈值为 0.25s。
故障事务的 abort marker 预期落在：

- `orders` partition 0 offset `5`；
- `orders` partition 1 offset `3`。

最近一次 quick 运行的恢复延迟约 0.25s，所有消费组追平延迟约 0.03–0.05s，
远低于 10s 上限。

### 多消费组竞争

验收启动 7 个消费者线程：

- `g-audit`：消费 3 个分区；
- `g-commit-watch`：消费 partition 2；
- `g-abort-watch`：消费 partition 0/1；
- `g-recovery-watch`：消费 3 个分区；
- `g-compete` 的 3 个成员分别竞争 partition 0/1/2。

每个消费者维护本地 offset，并把已处理位置提交到 SQLite
`consumer_offsets`。验收按分区把实际收到的值与 SQLite 中权威的
COMMITTED 记录按 offset 顺序比对，同时检查重复 offset、aborted/ongoing
泄漏和消费者错误。

### 持久化与有界内存

SQLite 表保存 topic、分区 offset、事务 generation、全部 records/markers、
消费组 offset、socket 事件和恢复事件。写入使用单连接 + 引擎锁串行化；
WAL 模式与 `synchronous=NORMAL` 兼顾本地验收速度和进程重启后的恢复。

内存中只保留当前 ONGOING generation 集合、活跃/最近连接状态和少量统计；
完整日志不缓存在 Python 列表中，已终态事务不进入活跃集合。验收使用
`tracemalloc` 峰值与引擎索引估算共同检查 16 MiB 状态预算；实际 quick
运行约 1.9–2.3 MiB。

## 验收报告

`python3 -m txn_broker.acceptance` 输出 JSON 报告，包含 `ok`、`fatal`、
`profile`、`duration_seconds`、`data_dir`、`host`、`port`、10 个 checks，
以及压力 workload、恢复延迟、消费组 lag、socket 计数、记录/marker 计数和
内存指标。检查 ID 与题目验收口径对应：

1. `commit-marker-once`
2. `abort-recovery-after-real-disconnect`
3. `recovery-lag-under-10-seconds`
4. `single-final-outcome-race`
5. `real-socket-interruption`
6. `offset-one-final-result`
7. `zero-invisible-data-leak`
8. `concurrent-stress-committed`
9. `bounded-broker-state-memory`
10. `multi-group-competition`

## 旧事件模拟层

`txn_broker.broker.TransactionBroker` 仍提供同步事件接口：`begin`、`data`、
`add_partition`、`commit`、`abort`、`restart`、`recover`、`disconnect`，
并支持 JSON 快照重启。它适合单元测试和演示 LSO/孤立 marker/epoch fencing；
真实 TCP 验收由新增 wire 层覆盖。
