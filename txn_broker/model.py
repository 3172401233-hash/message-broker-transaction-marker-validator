"""核心数据模型：事务状态与分区日志记录。"""

from dataclasses import dataclass, field
from typing import Dict, List, Set

# 事务生命周期状态
ONGOING = "ONGOING"        # 已 begin，尚未收到有效结束 marker
PREPARE_COMMIT = "PREPARE_COMMIT"
COMMITTED = "COMMITTED"
ABORTED = "ABORTED"

FINAL_STATES = frozenset({COMMITTED, ABORTED})

# 日志记录类型
RECORD_DATA = "DATA"
RECORD_COMMIT = "COMMIT_MARKER"
RECORD_ABORT = "ABORT_MARKER"


@dataclass
class Transaction:
    """一个生产者事务（transactional.id 维度）。"""

    txn_id: str
    producer_id: str
    epoch: int
    state: str = ONGOING
    partitions: Set[str] = field(default_factory=set)
    last_offset: Dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "txn_id": self.txn_id,
            "producer_id": self.producer_id,
            "epoch": self.epoch,
            "state": self.state,
            "partitions": sorted(self.partitions),
            "last_offset": dict(self.last_offset),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Transaction":
        return cls(
            txn_id=data["txn_id"],
            producer_id=data["producer_id"],
            epoch=data["epoch"],
            state=data["state"],
            partitions=set(data.get("partitions", [])),
            last_offset=dict(data.get("last_offset", {})),
        )


@dataclass
class LogRecord:
    """分区日志中的一条记录（数据记录或控制 marker）。"""

    offset: int
    kind: str
    txn_id: str
    epoch: int
    seq: int
    value: str = ""

    def to_dict(self) -> dict:
        return {
            "offset": self.offset,
            "kind": self.kind,
            "txn_id": self.txn_id,
            "epoch": self.epoch,
            "seq": self.seq,
            "value": self.value,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "LogRecord":
        return cls(
            offset=data["offset"],
            kind=data["kind"],
            txn_id=data["txn_id"],
            epoch=data["epoch"],
            seq=data["seq"],
            value=data.get("value", ""),
        )


def serialize_log(log: Dict[str, List[LogRecord]]) -> dict:
    return {
        partition: [record.to_dict() for record in records]
        for partition, records in log.items()
    }


def deserialize_log(data: dict) -> Dict[str, List[LogRecord]]:
    return {
        partition: [LogRecord.from_dict(item) for item in records]
        for partition, records in data.items()
    }
