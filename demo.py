"""端到端演示：断连导致 marker 缺失后的可见性与恢复。

运行：python3 demo.py
状态文件写到 ./artifacts/demo_state.json，重跑会先清空。
"""

import json
import os

from txn_broker import JsonStateStore, TransactionBroker, VisibilityCalculator
from txn_broker.model import ONGOING


STATE_PATH = os.path.join("artifacts", "demo_state.json")
PARTITION = "orders-0"


def dump(title, value):
    print("\n=== %s ===" % title)
    print(json.dumps(value, ensure_ascii=False, indent=2))


def main():
    if os.path.exists(STATE_PATH):
        os.unlink(STATE_PATH)

    broker = TransactionBroker(STATE_PATH)

    # 1) 两个事务交错写入同一分区。
    broker.handle_event(
        {"type": "begin", "txn_id": "txn-A", "producer_id": "p1", "epoch": 1}
    )
    broker.handle_event(
        {
            "type": "data",
            "txn_id": "txn-A",
            "producer_id": "p1",
            "epoch": 1,
            "partition": PARTITION,
            "seq": 0,
            "value": "A-1",
        }
    )
    broker.handle_event(
        {"type": "begin", "txn_id": "txn-B", "producer_id": "p2", "epoch": 1}
    )
    broker.handle_event(
        {
            "type": "data",
            "txn_id": "txn-B",
            "producer_id": "p2",
            "epoch": 1,
            "partition": PARTITION,
            "seq": 0,
            "value": "B-1",
        }
    )

    # 2) txn-A 正常提交，marker 落盘。
    broker.handle_event(
        {"type": "commit", "txn_id": "txn-A", "producer_id": "p1", "epoch": 1}
    )

    # 3) txn-B 又写了一条，随后连接中断：数据到了 broker，
    #    但 commit/abort marker 永远没有到达。
    broker.handle_event(
        {
            "type": "data",
            "txn_id": "txn-B",
            "producer_id": "p2",
            "epoch": 1,
            "partition": PARTITION,
            "seq": 1,
            "value": "B-2",
        }
    )
    broker.handle_event(
        {"type": "disconnect", "txn_id": "txn-B", "epoch": 1}
    )

    calc = VisibilityCalculator(broker.transactions, broker.log)
    dump(
        "断连后的可见性（LSO 被未结束事务卡住）",
        calc.partition_report(PARTITION),
    )
    dump(
        "read_uncommitted 越界读取（不应在正式消费中使用）",
        [record.value for record in calc.read_uncommitted(PARTITION)],
    )
    dump("read_committed 实际可见", [r.value for r in calc.read_committed(PARTITION)])
    dump("恢复顺序（待执行计划）", broker.recovery_order())

    # 4) 旧 epoch 尝试提交：必须被拒绝。
    try:
        broker.handle_event(
            {"type": "restart", "txn_id": "txn-B", "producer_id": "p2", "new_epoch": 2}
        )
        broker.handle_event(
            {"type": "abort", "txn_id": "txn-B", "producer_id": "p2", "epoch": 1}
        )
    except Exception as exc:  # noqa: BLE001 - 演示需要打印拒绝原因
        dump("旧 epoch 结束请求被拒绝", {"reason": getattr(exc, "reason", str(exc))})

    # 5) 孤立 marker：一个不存在的事务发来 commit，不能影响任何人。
    try:
        broker.handle_event(
            {"type": "commit", "txn_id": "txn-GHOST", "producer_id": "p9", "epoch": 1}
        )
    except Exception as exc:  # noqa: BLE001
        dump("孤立 marker 被拒绝", {"reason": getattr(exc, "reason", str(exc))})

    # 6) 协调者执行恢复，给所有 ONGOING 事务补 abort marker。
    dump("执行 recover", broker.handle_event({"type": "recover"}))
    calc = VisibilityCalculator(broker.transactions, broker.log)
    dump("恢复后的可见性", calc.partition_report(PARTITION))
    dump("恢复顺序（含已执行记录）", broker.recovery_events)
    dump(
        "事务终态",
        {tid: txn.state for tid, txn in broker.transactions.items()},
    )
    assert all(txn.state != ONGOING for txn in broker.transactions.values())
    print("\n状态快照已持久化到 %s" % STATE_PATH)


if __name__ == "__main__":
    main()
