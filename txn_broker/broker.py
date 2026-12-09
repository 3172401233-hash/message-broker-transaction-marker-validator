"""事务型 broker 模拟器核心。

处理 begin / data / add_partition / commit / abort / restart /
recover / disconnect 事件，维护事务状态与各分区日志，并在每个
事件成功处理后把全量状态持久化到 JSON。

关键规则（模拟 Kafka 事务语义）：
* 旧 producer epoch 的结束请求一律拒绝（fenced epoch 不能提交）；
* 找不到事务或事务已结束的 marker 是孤立 marker，不能关闭任何
  （包括之后新建的）事务；
* 连接中断只记录审计信息，已写入的数据保留、事务保持 ONGOING；
* 恢复时由协调者给所有未完成事务补写 abort marker。
"""

from typing import Dict, List, Optional

from .model import (
    ABORTED,
    COMMITTED,
    FINAL_STATES,
    ONGOING,
    RECORD_ABORT,
    RECORD_COMMIT,
    RECORD_DATA,
    LogRecord,
    Transaction,
    deserialize_log,
    serialize_log,
)
from .persistence import JsonStateStore


class RejectedEvent(Exception):
    """事件被 broker 拒绝时抛出，原因保存在 ``reason`` 中。"""

    def __init__(self, reason: str, event: dict):
        super().__init__("%s: %r" % (reason, event))
        self.reason = reason
        self.event = event


class TransactionBroker:
    def __init__(self, state_path: Optional[str] = None):
        self.transactions: Dict[str, Transaction] = {}
        self.log: Dict[str, List[LogRecord]] = {}
        self.producer_epochs: Dict[str, int] = {}
        self.audit: List[dict] = []
        self.recovery_events: List[dict] = []
        self.event_count = 0
        self.store = JsonStateStore(state_path) if state_path else None
        self._restore_if_possible()

    # ------------------------------------------------------------------
    # 事件入口
    # ------------------------------------------------------------------
    def handle_event(self, event: dict) -> dict:
        """处理单个事件，返回结果描述；非法事件抛 :class:`RejectedEvent`。"""
        event_type = event["type"]
        handler = {
            "begin": self._handle_begin,
            "data": self._handle_data,
            "add_partition": self._handle_add_partition,
            "commit": self._handle_end,
            "abort": self._handle_end,
            "restart": self._handle_restart,
            "recover": self._handle_recover,
            "disconnect": self._handle_disconnect,
        }.get(event_type)
        if handler is None:
            raise RejectedEvent("unknown_event_type", event)
        result = handler(event)
        self.event_count += 1
        self._persist()
        return result

    # ------------------------------------------------------------------
    # begin / data / 分区注册
    # ------------------------------------------------------------------
    def _handle_begin(self, event: dict) -> dict:
        txn_id = event["txn_id"]
        producer_id = event["producer_id"]
        epoch = int(event["epoch"])
        self._check_producer_epoch(producer_id, epoch, event)

        existing = self.transactions.get(txn_id)
        if existing is None:
            txn = Transaction(txn_id, producer_id, epoch)
            self.transactions[txn_id] = txn
        elif existing.state in FINAL_STATES:
            if epoch <= existing.epoch:
                self._reject("stale_epoch_reopen", event)
            existing.state = ONGOING
            existing.epoch = epoch
            existing.producer_id = producer_id
            txn = existing
        else:
            if epoch < existing.epoch:
                self._reject("fenced_epoch", event)
            if epoch > existing.epoch:
                existing.epoch = epoch
            txn = existing
        self.producer_epochs[producer_id] = max(
            self.producer_epochs.get(producer_id, 0), epoch
        )
        return {"action": "begin", "txn_id": txn_id, "state": txn.state}

    def _handle_add_partition(self, event: dict) -> dict:
        txn = self._require_ongoing(event)
        self._check_txn_epoch(txn, event)
        partition = event["partition"]
        txn.partitions.add(partition)
        self.log.setdefault(partition, [])
        return {
            "action": "add_partition",
            "txn_id": txn.txn_id,
            "partition": partition,
        }

    def _handle_data(self, event: dict) -> dict:
        txn = self._require_ongoing(event)
        self._check_txn_epoch(txn, event)
        partition = event["partition"]
        records = self.log.setdefault(partition, [])
        offset = len(records)
        record = LogRecord(
            offset=offset,
            kind=RECORD_DATA,
            txn_id=txn.txn_id,
            epoch=int(event["epoch"]),
            seq=int(event["seq"]),
            value=str(event.get("value", "")),
        )
        records.append(record)
        txn.partitions.add(partition)
        txn.last_offset[partition] = offset
        return {
            "action": "data",
            "txn_id": txn.txn_id,
            "partition": partition,
            "offset": offset,
        }

    # ------------------------------------------------------------------
    # commit / abort marker
    # ------------------------------------------------------------------
    def _handle_end(self, event: dict) -> dict:
        txn_id = event["txn_id"]
        txn = self.transactions.get(txn_id)
        if txn is None:
            # 没有对应事务的 marker 是孤立 marker，直接拒绝。
            self._reject("orphan_marker_unknown_transaction", event)
        if txn.state in FINAL_STATES:
            # 事务已经结束，再来 marker 仍然是孤立 marker，
            # 不允许它影响之后可能新建的同名事务。
            self._reject("orphan_marker_transaction_closed", event)
        self._check_txn_epoch(txn, event)

        kind = RECORD_COMMIT if event["type"] == "commit" else RECORD_ABORT
        new_state = COMMITTED if kind == RECORD_COMMIT else ABORTED
        written = []
        for partition in sorted(txn.partitions):
            records = self.log.setdefault(partition, [])
            marker = LogRecord(
                offset=len(records),
                kind=kind,
                txn_id=txn.txn_id,
                epoch=txn.epoch,
                seq=-1,
            )
            records.append(marker)
            txn.last_offset[partition] = marker.offset
            written.append(
                {
                    "partition": partition,
                    "offset": marker.offset,
                    "kind": kind,
                }
            )
        txn.state = new_state
        entry = {
            "order": len(self.recovery_events),
            "txn_id": txn_id,
            "action": kind,
            "markers": written,
            "trigger": "client",
        }
        self.recovery_events.append(entry)
        return {
            "action": event["type"],
            "txn_id": txn_id,
            "state": new_state,
            "markers": written,
        }

    # ------------------------------------------------------------------
    # 重启 / 恢复 / 断连
    # ------------------------------------------------------------------
    def _handle_restart(self, event: dict) -> dict:
        txn_id = event["txn_id"]
        producer_id = event["producer_id"]
        new_epoch = int(event["new_epoch"])
        current = self.producer_epochs.get(producer_id, 0)
        if new_epoch <= current:
            self._reject("restart_epoch_not_advanced", event)
        self.producer_epochs[producer_id] = new_epoch

        txn = self.transactions.get(txn_id)
        fenced = []
        if txn is not None and txn.state == ONGOING:
            if new_epoch <= txn.epoch:
                self._reject("restart_epoch_not_advanced", event)
            fenced.append(txn_id)
            # 事务保持 ONGOING（已写入的数据仍在日志里），但 epoch
            # 推进到新值：旧 epoch 的 data/commit/abort 从此被 fence，
            # 该事务只能由恢复流程补 abort marker 结束。
            txn.epoch = new_epoch
        self.audit.append(
            {
                "event": "restart",
                "txn_id": txn_id,
                "producer_id": producer_id,
                "new_epoch": new_epoch,
                "fenced_open_transactions": fenced,
            }
        )
        return {
            "action": "restart",
            "producer_id": producer_id,
            "epoch": new_epoch,
            "fenced_open_transactions": fenced,
        }

    def _handle_recover(self, event: dict) -> dict:
        open_txns = [
            txn
            for txn in self.transactions.values()
            if txn.state == ONGOING
        ]
        open_txns.sort(key=lambda item: item.txn_id)
        order = []
        for txn in open_txns:
            markers = []
            for partition in sorted(txn.partitions):
                records = self.log.setdefault(partition, [])
                marker = LogRecord(
                    offset=len(records),
                    kind=RECORD_ABORT,
                    txn_id=txn.txn_id,
                    epoch=txn.epoch,
                    seq=-1,
                )
                records.append(marker)
                txn.last_offset[partition] = marker.offset
                markers.append(
                    {
                        "partition": partition,
                        "offset": marker.offset,
                        "kind": RECORD_ABORT,
                    }
                )
            txn.state = ABORTED
            entry = {
                "order": len(self.recovery_events),
                "txn_id": txn.txn_id,
                "action": RECORD_ABORT,
                "markers": markers,
                "trigger": "recover",
            }
            self.recovery_events.append(entry)
            order.append(entry)
        return {"action": "recover", "aborted": order}

    def _handle_disconnect(self, event: dict) -> dict:
        # 断连不改变任何状态：broker 已收到的数据保留，
        # 没有 commit/abort marker，事务继续处于 ONGOING。
        self.audit.append(
            {
                "event": "disconnect",
                "txn_id": event.get("txn_id"),
                "epoch": event.get("epoch"),
                "note": "connection lost before end marker; transaction stays ONGOING",
            }
        )
        return {"action": "disconnect", "state_changed": False}

    # ------------------------------------------------------------------
    # 恢复顺序（待执行计划 + 已执行记录）
    # ------------------------------------------------------------------
    def recovery_order(self) -> dict:
        """返回当前未完成事务的 abort 计划，按 txn_id 排序。"""
        pending = []
        order = 0
        for txn in sorted(
            (t for t in self.transactions.values() if t.state == ONGOING),
            key=lambda item: item.txn_id,
        ):
            pending.append(
                {
                    "order": order,
                    "txn_id": txn.txn_id,
                    "epoch": txn.epoch,
                    "partitions": sorted(txn.partitions),
                    "planned_action": RECORD_ABORT,
                }
            )
            order += 1
        return {
            "pending": pending,
            "executed": list(self.recovery_events),
        }

    # ------------------------------------------------------------------
    # 校验辅助
    # ------------------------------------------------------------------
    def _require_ongoing(self, event: dict) -> Transaction:
        txn = self.transactions.get(event["txn_id"])
        if txn is None:
            self._reject("unknown_transaction", event)
        if txn.state in FINAL_STATES:
            self._reject("transaction_not_ongoing", event)
        return txn

    def _check_txn_epoch(self, txn: Transaction, event: dict) -> None:
        epoch = int(event["epoch"])
        if epoch < txn.epoch:
            self._reject("fenced_epoch", event)
        if epoch > txn.epoch:
            self._reject("future_epoch", event)

    def _check_producer_epoch(
        self, producer_id: str, epoch: int, event: dict
    ) -> None:
        highest = self.producer_epochs.get(producer_id)
        if highest is not None and epoch < highest:
            self._reject("fenced_producer_epoch", event)

    def _reject(self, reason: str, event: dict):
        self.audit.append({"event": "rejected", "reason": reason, "detail": event})
        self._persist()
        raise RejectedEvent(reason, event)

    # ------------------------------------------------------------------
    # 快照 / 恢复
    # ------------------------------------------------------------------
    def snapshot(self) -> dict:
        return {
            "version": 1,
            "event_count": self.event_count,
            "producer_epochs": dict(self.producer_epochs),
            "transactions": {
                txn_id: txn.to_dict()
                for txn_id, txn in self.transactions.items()
            },
            "log": serialize_log(self.log),
            "audit": list(self.audit),
            "recovery_events": list(self.recovery_events),
        }

    def _persist(self) -> None:
        if self.store is not None:
            self.store.save(self.snapshot())

    def _restore_if_possible(self) -> None:
        if self.store is None:
            return
        data = self.store.load()
        if data is None:
            return
        self.event_count = int(data.get("event_count", 0))
        self.producer_epochs = {
            key: int(value) for key, value in data.get("producer_epochs", {}).items()
        }
        self.transactions = {
            txn_id: Transaction.from_dict(payload)
            for txn_id, payload in data.get("transactions", {}).items()
        }
        self.log = deserialize_log(data.get("log", {}))
        self.audit = list(data.get("audit", []))
        self.recovery_events = list(data.get("recovery_events", []))
