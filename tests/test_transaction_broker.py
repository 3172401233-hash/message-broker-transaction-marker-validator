import os
import tempfile
import unittest

from txn_broker import JsonStateStore, TransactionBroker, VisibilityCalculator
from txn_broker.broker import RejectedEvent
from txn_broker.model import (
    ABORTED,
    COMMITTED,
    ONGOING,
    RECORD_ABORT,
    RECORD_COMMIT,
    RECORD_DATA,
)


def data_event(txn_id, partition, seq, epoch=1, producer_id=None, value=None):
    return {
        "type": "data",
        "txn_id": txn_id,
        "producer_id": producer_id or ("p-" + txn_id),
        "epoch": epoch,
        "partition": partition,
        "seq": seq,
        "value": value if value is not None else "%s-%d" % (txn_id, seq),
    }


def begin_event(txn_id, epoch=1, producer_id=None):
    return {
        "type": "begin",
        "txn_id": txn_id,
        "producer_id": producer_id or ("p-" + txn_id),
        "epoch": epoch,
    }


class PartialBatchTest(unittest.TestCase):
    """部分批次：一个事务已提交，另一个断连，LSO 阻断后续 offset。"""

    def setUp(self):
        self.broker = TransactionBroker()
        self.partition = "p-0"
        self.broker.handle_event(begin_event("A"))
        self.broker.handle_event(
            data_event("A", self.partition, 0, producer_id="p-A")
        )
        self.broker.handle_event(begin_event("B"))
        self.broker.handle_event(
            data_event("B", self.partition, 0, producer_id="p-B")
        )
        self.broker.handle_event(
            {"type": "commit", "txn_id": "A", "producer_id": "p-A", "epoch": 1}
        )
        self.broker.handle_event(
            data_event("B", self.partition, 1, producer_id="p-B")
        )
        self.broker.handle_event({"type": "disconnect", "txn_id": "B", "epoch": 1})

    def test_transaction_stays_ongoing_after_disconnect(self):
        self.assertEqual(
            self.broker.transactions["A"].state, COMMITTED
        )
        self.assertEqual(self.broker.transactions["B"].state, ONGOING)

    def test_lso_blocks_at_first_ongoing_offset(self):
        calc = VisibilityCalculator(self.broker.transactions, self.broker.log)
        report = calc.partition_report(self.partition)
        # offset 0 是已提交事务 A 的数据；offset 1 起是未结束事务 B。
        self.assertEqual(report["last_stable_offset"], 1)
        self.assertEqual(report["visible_offsets"], [0])
        self.assertIn(1, report["blocked_offsets"])
        self.assertEqual(calc.blocked_offset(self.partition), 1)

    def test_read_uncommitted_crosses_open_transaction(self):
        calc = VisibilityCalculator(self.broker.transactions, self.broker.log)
        dirty = calc.read_uncommitted(self.partition)
        self.assertEqual([record.txn_id for record in dirty], ["A", "B", "B"])
        safe = calc.read_committed(self.partition)
        self.assertEqual([record.txn_id for record in safe], ["A"])

    def test_recovery_aborts_open_transaction_and_releases_lso(self):
        result = self.broker.handle_event({"type": "recover"})
        self.assertEqual(len(result["aborted"]), 1)
        self.assertEqual(result["aborted"][0]["txn_id"], "B")
        self.assertEqual(self.broker.transactions["B"].state, ABORTED)

        calc = VisibilityCalculator(self.broker.transactions, self.broker.log)
        report = calc.partition_report(self.partition)
        # 没有未结束事务后 LSO 推进到日志末尾。
        self.assertEqual(
            report["last_stable_offset"], report["log_end_offset"]
        )
        # offset 0=A 数据(可见)，1=B 数据，2=A 的 commit marker，
        # 3=B 第二条数据，4=恢复时补写的 abort marker。
        invisible = [item["offset"] for item in report["invisible_messages"]]
        self.assertEqual(invisible, [1, 3])
        self.assertEqual(report["blocked_offsets"], [])
        self.assertEqual(
            [record.value for record in calc.read_committed(self.partition)],
            ["A-0"],
        )

    def test_markers_are_never_consumer_visible(self):
        self.broker.handle_event({"type": "recover"})
        calc = VisibilityCalculator(self.broker.transactions, self.broker.log)
        kinds = {
            record.offset: record.kind
            for record in self.broker.log[self.partition]
        }
        self.assertIn(RECORD_COMMIT, kinds.values())
        self.assertIn(RECORD_ABORT, kinds.values())
        for record in calc.read_committed(self.partition):
            self.assertEqual(record.kind, RECORD_DATA)


class ProducerRestartTest(unittest.TestCase):
    def setUp(self):
        self.broker = TransactionBroker()
        self.broker.handle_event(begin_event("T", epoch=1))
        self.broker.handle_event(data_event("T", "p-0", 0))
        self.broker.handle_event(
            {
                "type": "restart",
                "txn_id": "T",
                "producer_id": "p-T",
                "new_epoch": 2,
            }
        )

    def test_old_epoch_cannot_commit(self):
        with self.assertRaises(RejectedEvent) as ctx:
            self.broker.handle_event(
                {"type": "commit", "txn_id": "T", "producer_id": "p-T", "epoch": 1}
            )
        self.assertEqual(ctx.exception.reason, "fenced_epoch")
        self.assertEqual(self.broker.transactions["T"].state, ONGOING)

    def test_old_epoch_data_is_rejected(self):
        with self.assertRaises(RejectedEvent) as ctx:
            self.broker.handle_event(data_event("T", "p-0", 1, epoch=1))
        self.assertEqual(ctx.exception.reason, "fenced_epoch")

    def test_restart_must_advance_epoch(self):
        with self.assertRaises(RejectedEvent) as ctx:
            self.broker.handle_event(
                {
                    "type": "restart",
                    "txn_id": "T",
                    "producer_id": "p-T",
                    "new_epoch": 2,
                }
            )
        self.assertEqual(ctx.exception.reason, "restart_epoch_not_advanced")

    def test_new_epoch_starts_fresh_transaction_after_recovery(self):
        self.broker.handle_event({"type": "recover"})
        self.assertEqual(self.broker.transactions["T"].state, ABORTED)
        # 同一事务 id 用更高 epoch 重新开启，是全新事务。
        self.broker.handle_event(begin_event("T", epoch=3))
        self.broker.handle_event(data_event("T", "p-0", 0, epoch=3))
        self.broker.handle_event(
            {"type": "commit", "txn_id": "T", "producer_id": "p-T", "epoch": 3}
        )
        self.assertEqual(self.broker.transactions["T"].state, COMMITTED)


class OrphanMarkerTest(unittest.TestCase):
    def setUp(self):
        self.broker = TransactionBroker()

    def test_unknown_transaction_marker_is_orphan(self):
        with self.assertRaises(RejectedEvent) as ctx:
            self.broker.handle_event(
                {
                    "type": "commit",
                    "txn_id": "ghost",
                    "producer_id": "p-x",
                    "epoch": 1,
                }
            )
        self.assertEqual(
            ctx.exception.reason, "orphan_marker_unknown_transaction"
        )
        self.assertNotIn("ghost", self.broker.transactions)

    def test_orphan_marker_cannot_close_new_transaction(self):
        # 迟到 marker 落在已关闭事务上 -> 孤立 marker，拒绝且不写日志；
        # 之后同名新建的事务不受它影响。
        self.broker.handle_event(begin_event("T", epoch=1))
        self.broker.handle_event(data_event("T", "p-0", 0))
        self.broker.handle_event(
            {"type": "commit", "txn_id": "T", "producer_id": "p-T", "epoch": 1}
        )
        with self.assertRaises(RejectedEvent) as ctx:
            self.broker.handle_event(
                {"type": "abort", "txn_id": "T", "producer_id": "p-T", "epoch": 1}
            )
        self.assertEqual(
            ctx.exception.reason, "orphan_marker_transaction_closed"
        )
        self.assertEqual(self.broker.transactions["T"].state, COMMITTED)

        # 同名事务以更高 epoch 重新开启，孤立 marker 没有关闭它。
        self.broker.handle_event(begin_event("T", epoch=2))
        self.broker.handle_event(data_event("T", "p-0", 0, epoch=2))
        self.assertEqual(self.broker.transactions["T"].state, ONGOING)

        # 被拒绝的孤立 marker 没有占用任何 offset，日志长度不变。
        marker_offsets = [
            record.offset
            for record in self.broker.log["p-0"]
            if record.kind in (RECORD_COMMIT, RECORD_ABORT)
        ]
        self.assertEqual(marker_offsets, [1])

        self.broker.handle_event(
            {"type": "abort", "txn_id": "T", "producer_id": "p-T", "epoch": 2}
        )
        self.assertEqual(self.broker.transactions["T"].state, ABORTED)


class PersistenceTest(unittest.TestCase):
    def test_state_survives_broker_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "state.json")
            broker = TransactionBroker(path)
            broker.handle_event(begin_event("A"))
            broker.handle_event(data_event("A", "p-0", 0))
            broker.handle_event(
                {"type": "commit", "txn_id": "A", "producer_id": "p-A", "epoch": 1}
            )
            broker.handle_event(begin_event("B"))
            broker.handle_event(data_event("B", "p-0", 0))
            broker.handle_event({"type": "disconnect", "txn_id": "B", "epoch": 1})
            self.assertTrue(os.path.exists(path))

            # 模拟进程重启：新建 broker 实例并从 JSON 恢复。
            revived = TransactionBroker(path)
            self.assertEqual(revived.transactions["A"].state, COMMITTED)
            self.assertEqual(revived.transactions["B"].state, ONGOING)
            self.assertEqual(len(revived.log["p-0"]), 3)
            calc = VisibilityCalculator(revived.transactions, revived.log)
            self.assertEqual(calc.last_stable_offset("p-0"), 2)

            # 恢复流程在重启后的实例上继续可用。
            revived.handle_event({"type": "recover"})
            self.assertEqual(revived.transactions["B"].state, ABORTED)

            # 再次重启，终态仍然持久。
            revived_again = TransactionBroker(path)
            self.assertEqual(
                revived_again.transactions["B"].state, ABORTED
            )

    def test_each_event_is_persisted(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "state.json")
            broker = TransactionBroker(path)
            broker.handle_event(begin_event("A"))
            broker.handle_event(data_event("A", "p-0", 0))
            raw = JsonStateStore(path).load()
            self.assertEqual(raw["event_count"], 2)
            self.assertIn("A", raw["transactions"])


class RecoveryOrderTest(unittest.TestCase):
    def test_pending_order_is_deterministic(self):
        broker = TransactionBroker()
        for txn_id in ("zeta", "alpha", "mid"):
            broker.handle_event(begin_event(txn_id))
            broker.handle_event(data_event(txn_id, "p-0", 0))
        plan = broker.recovery_order()
        self.assertEqual(
            [item["txn_id"] for item in plan["pending"]],
            ["alpha", "mid", "zeta"],
        )
        result = broker.handle_event({"type": "recover"})
        self.assertEqual(
            [item["txn_id"] for item in result["aborted"]],
            ["alpha", "mid", "zeta"],
        )
        executed = broker.recovery_order()["executed"]
        self.assertEqual([item["order"] for item in executed], [0, 1, 2])
        self.assertTrue(
            all(item["trigger"] == "recover" for item in executed)
        )


if __name__ == "__main__":
    unittest.main()
