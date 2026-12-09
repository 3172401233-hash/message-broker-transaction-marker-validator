"""offset 可见性计算。

模拟 Kafka read_committed 消费者的核心规则：

* 每个分区维护一个 last stable offset（LSO）：所有在该分区写过数据、
  且仍处于 ONGOING 的事务，其首条记录 offset 的最小值；没有未完成
  事务时 LSO 等于日志长度（high-watermark 语义在此一并模拟）。
* offset >= LSO 的记录一律"阻断"，消费者暂不能越过未结束事务读取。
* LSO 之前：已提交事务和非事务记录可见；已 abort 事务的记录不可见；
  控制 marker 不返回给消费者。
* read_uncommitted 模式可以越过未结束事务，读到 ONGOING 事务的数据，
  用来演示题目中的错误读取场景。
"""

from typing import Dict, List, Optional

from .model import (
    ABORTED,
    COMMITTED,
    ONGOING,
    RECORD_ABORT,
    RECORD_COMMIT,
    RECORD_DATA,
    LogRecord,
    Transaction,
)

VISIBLE = "VISIBLE"
INVISIBLE = "INVISIBLE"
BLOCKED = "BLOCKED"


class VisibilityCalculator:
    def __init__(
        self,
        transactions: Dict[str, Transaction],
        log: Dict[str, List[LogRecord]],
    ):
        self.transactions = transactions
        self.log = log

    def last_stable_offset(self, partition: str) -> int:
        records = self.log.get(partition, [])
        first_offsets = []
        for record in records:
            if record.kind != RECORD_DATA:
                continue
            txn = self.transactions.get(record.txn_id)
            if txn is not None and txn.state == ONGOING:
                first_offsets.append(record.offset)
        if not first_offsets:
            return len(records)
        return min(first_offsets)

    def classify(self, partition: str, record: LogRecord, lso: int) -> str:
        if record.kind in (RECORD_COMMIT, RECORD_ABORT):
            return INVISIBLE
        txn = self.transactions.get(record.txn_id)
        if txn is None:
            return VISIBLE if record.offset < lso else BLOCKED
        if txn.state == COMMITTED:
            return VISIBLE if record.offset < lso else BLOCKED
        if txn.state == ABORTED:
            return INVISIBLE
        return BLOCKED

    def partition_report(self, partition: str) -> dict:
        records = self.log.get(partition, [])
        lso = self.last_stable_offset(partition)
        offsets = []
        invisible_messages = []
        blocked_offsets = []
        visible_offsets = []
        for record in records:
            status = self.classify(partition, record, lso)
            entry = {
                "offset": record.offset,
                "kind": record.kind,
                "txn_id": record.txn_id,
                "epoch": record.epoch,
                "status": status,
            }
            offsets.append(entry)
            if status == INVISIBLE and record.kind == RECORD_DATA:
                invisible_messages.append(entry)
            elif status == BLOCKED:
                blocked_offsets.append(record.offset)
            elif status == VISIBLE:
                visible_offsets.append(record.offset)
        return {
            "partition": partition,
            "log_end_offset": len(records),
            "last_stable_offset": lso,
            "offsets": offsets,
            "visible_offsets": visible_offsets,
            "invisible_messages": invisible_messages,
            "blocked_offsets": blocked_offsets,
        }

    def full_report(self) -> dict:
        partitions = {}
        all_invisible = []
        all_blocked = {}
        for partition in sorted(self.log.keys()):
            report = self.partition_report(partition)
            partitions[partition] = report
            for entry in report["invisible_messages"]:
                all_invisible.append(
                    {"partition": partition, **entry}
                )
            all_blocked[partition] = report["blocked_offsets"]
        return {
            "partitions": partitions,
            "invisible_messages": all_invisible,
            "blocked_offsets": all_blocked,
        }

    def read_committed(self, partition: str) -> List[LogRecord]:
        report = self.partition_report(partition)
        visible = set(report["visible_offsets"])
        return [
            record
            for record in self.log.get(partition, [])
            if record.offset in visible
        ]

    def read_uncommitted(self, partition: str) -> List[LogRecord]:
        # 演示越界读取：跳过控制 marker，其余数据记录全部返回，
        # 包括尚未结束事务（含断连孤儿事务）写入的记录。
        return [
            record
            for record in self.log.get(partition, [])
            if record.kind == RECORD_DATA
        ]

    def blocked_offset(self, partition: str) -> Optional[int]:
        lso = self.last_stable_offset(partition)
        if lso >= len(self.log.get(partition, [])):
            return None
        return lso
