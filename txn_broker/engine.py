"""Concurrency-safe transaction and offset visibility engine."""

import logging
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .errors import BrokerError
from .storage import BrokerStorage

LOGGER = logging.getLogger("txn_broker.engine")

ONGOING = "ONGOING"
COMMITTED = "COMMITTED"
ABORTED = "ABORTED"

DATA = "DATA"
COMMIT_MARKER = "COMMIT_MARKER"
ABORT_MARKER = "ABORT_MARKER"


@dataclass
class BrokerConfig:
    host: str = "127.0.0.1"
    port: int = 0
    data_dir: str = ""
    recovery_timeout_seconds: float = 0.25
    scan_interval_seconds: float = 0.02
    max_poll_rows: int = 2000
    memory_budget_bytes: int = 16 * 1024 * 1024


def estimate_object_bytes(value: Any, seen: Optional[set] = None) -> int:
    if seen is None:
        seen = set()
    marker = id(value)
    if marker in seen:
        return 0
    seen.add(marker)
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 49
    if isinstance(value, (bytes, bytearray)):
        return len(value) + 33
    if isinstance(value, dict):
        return 64 + sum(
            estimate_object_bytes(key, seen) + estimate_object_bytes(item, seen)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return 56 + sum(estimate_object_bytes(item, seen) for item in value)
    if isinstance(value, int):
        return 28
    if isinstance(value, float):
        return 24
    return sys.getsizeof(value)


class TransactionEngine:
    def __init__(self, storage: BrokerStorage, config: BrokerConfig):
        self.storage = storage
        self.config = config
        self.lock = threading.RLock()
        self.now = time.time
        self.active_generations = set()
        self.connection_states: Dict[str, dict] = {}
        self.counters: Dict[str, int] = {
            "connections_accepted": 0,
            "connections_closed": 0,
            "connections_reset": 0,
            "client_requests": 0,
        }
        self.max_state_memory_bytes = 0
        self._reaper_stop: Optional[threading.Event] = None
        self._reaper_thread: Optional[threading.Thread] = None
        for row in storage.list_ongoing_transactions():
            self.active_generations.add(row["generation"])
        self._sample_memory_locked()

    def start_reaper(self) -> None:
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            return
        self._reaper_stop = threading.Event()
        self._reaper_thread = threading.Thread(
            target=self._reap_loop,
            name="txn-marker-reaper",
            daemon=True,
        )
        self._reaper_thread.start()

    def stop_reaper(self) -> None:
        if self._reaper_stop is not None:
            self._reaper_stop.set()
        if self._reaper_thread is not None:
            self._reaper_thread.join(timeout=2.0)

    def close(self) -> None:
        self.stop_reaper()
        self.storage.close()

    def _reap_loop(self) -> None:
        stop_event = self._reaper_stop
        while stop_event is not None and not stop_event.wait(
            self.config.scan_interval_seconds
        ):
            try:
                self.recover_timed_out()
            except Exception:  # noqa: BLE001 - reaper must stay alive
                LOGGER.exception("transaction recovery scan failed")

    def dispatch(self, operation: str, params: Dict[str, Any], context: Dict[str, Any]) -> dict:
        self.counters["client_requests"] += 1
        handler = getattr(self, "op_" + operation, None)
        if handler is None:
            raise BrokerError("unknown_op", "unknown operation: %s" % operation)
        return handler(params or {}, context or {})

    def op_create_topic(self, params: dict, context: dict) -> dict:
        topic = self._required_string(params, "topic")
        partition_count = int(params.get("partition_count", 3))
        if partition_count < 1 or partition_count > 64:
            raise BrokerError("invalid_partition_count", "partition_count must be 1..64")
        with self.lock:
            self.storage.create_topic(topic, partition_count, self.now())
            self._sample_memory_locked()
        return {"topic": topic, "partition_count": partition_count}

    def op_begin(self, params: dict, context: dict) -> dict:
        txn_id = self._required_string(params, "txn_id")
        producer_id = self._required_string(params, "producer_id")
        epoch = int(params.get("epoch", 1))
        if epoch < 0:
            raise BrokerError("invalid_epoch", "epoch must be non-negative")
        connection_id = context.get("connection_id") or params.get("connection_id")
        timestamp = self.now()
        with self.lock:
            highest = self.storage.max_epoch(producer_id, txn_id)
            if epoch < highest:
                raise BrokerError(
                    "fenced_epoch",
                    "epoch %s is behind highest epoch %s" % (epoch, highest),
                    {"txn_id": txn_id, "producer_id": producer_id},
                )
            if epoch == highest:
                existing = self.storage.get_transaction_by_identity(
                    producer_id, txn_id, epoch
                )
                if existing is not None and existing["state"] == ONGOING:
                    return {
                        "generation": existing["generation"],
                        "txn_id": txn_id,
                        "producer_id": producer_id,
                        "epoch": epoch,
                        "state": ONGOING,
                        "idempotent": True,
                    }
                raise BrokerError(
                    "epoch_not_advanced",
                    "a finalized transaction cannot be reopened with the same epoch",
                )
            generation = "txn-%s" % uuid.uuid4().hex
            self.storage.insert_transaction(
                {
                    "generation": generation,
                    "txn_id": txn_id,
                    "producer_id": producer_id,
                    "epoch": epoch,
                    "state": ONGOING,
                    "outcome": None,
                    "connection_id": connection_id,
                    "created_at": timestamp,
                    "updated_at": timestamp,
                    "last_activity_at": timestamp,
                    "finalized_at": None,
                    "trigger": None,
                }
            )
            self.active_generations.add(generation)
            self._sample_memory_locked()
        return {
            "generation": generation,
            "txn_id": txn_id,
            "producer_id": producer_id,
            "epoch": epoch,
            "state": ONGOING,
        }

    def op_write(self, params: dict, context: dict) -> dict:
        topic = self._required_string(params, "topic")
        partition = int(params.get("partition", 0))
        generation = self._require_generation(params)
        seq = int(params.get("seq", 0))
        value = str(params.get("value", ""))
        with self.lock:
            self._require_partition(topic, partition)
            transaction = self._require_ongoing_generation(generation)
            self._check_epoch(transaction, params)
            timestamp = self.now()
            offset = self.storage.append_record(
                topic=topic,
                partition=partition,
                kind=DATA,
                generation=generation,
                txn_id=transaction["txn_id"],
                epoch=int(transaction["epoch"]),
                seq=seq,
                value=value,
                now=timestamp,
            )
            self.storage.touch_transaction(generation, timestamp)
            self._sample_memory_locked()
        return {
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "generation": generation,
            "seq": seq,
        }

    def op_commit(self, params: dict, context: dict) -> dict:
        return self._end_transaction(params, COMMITTED, "client")

    def op_abort(self, params: dict, context: dict) -> dict:
        return self._end_transaction(params, ABORTED, "client")

    def op_recover(self, params: dict, context: dict) -> dict:
        return {"aborted": self.recover_all(trigger=str(params.get("trigger", "admin")))}

    def op_poll(self, params: dict, context: dict) -> dict:
        group_id = self._required_string(params, "group_id")
        topic = self._required_string(params, "topic")
        partition = int(params.get("partition", 0))
        start_offset = int(params.get("offset", 0))
        max_records = int(params.get("max_records", 200))
        if start_offset < 0:
            raise BrokerError("invalid_offset", "offset must be non-negative")
        max_records = max(1, min(max_records, 1000))
        with self.lock:
            self._require_partition(topic, partition)
            lso = self.storage.last_stable_offset(topic, partition)
            log_end = self.storage.log_end(topic, partition)
            scan_end = min(lso, start_offset + self.config.max_poll_rows)
            rows = self.storage.list_records_for_poll(
                topic, partition, start_offset, scan_end, self.config.max_poll_rows
            )
            records = []
            last_offset = start_offset - 1
            for row in rows:
                last_offset = int(row["offset"])
                if row["kind"] != DATA:
                    continue
                if row["txn_state"] == COMMITTED:
                    records.append(
                        {
                            "topic": topic,
                            "partition": partition,
                            "offset": int(row["offset"]),
                            "seq": int(row["seq"]),
                            "value": row["value"],
                            "txn_id": row["txn_id"],
                            "epoch": int(row["epoch"]),
                            "generation": row["generation"],
                        }
                    )
                    if len(records) >= max_records:
                        break
            next_offset = last_offset + 1 if rows else start_offset
            blocked_offset = lso if lso < log_end and start_offset < lso else None
            result = {
                "group_id": group_id,
                "topic": topic,
                "partition": partition,
                "records": records,
                "next_offset": next_offset,
                "lso": lso,
                "log_end": log_end,
                "blocked_offset": blocked_offset,
            }
        return result

    def op_commit_offsets(self, params: dict, context: dict) -> dict:
        group_id = self._required_string(params, "group_id")
        topic = self._required_string(params, "topic")
        offsets = params.get("offsets") or {}
        if not isinstance(offsets, dict):
            raise BrokerError("invalid_offsets", "offsets must be an object")
        timestamp = self.now()
        with self.lock:
            for partition_text, offset in offsets.items():
                partition = int(partition_text)
                self._require_partition(topic, partition)
                self.storage.set_consumer_offset(
                    group_id, topic, partition, int(offset), timestamp
                )
        return {"group_id": group_id, "topic": topic, "committed": dict(offsets)}

    def op_group_offsets(self, params: dict, context: dict) -> dict:
        group_id = self._required_string(params, "group_id")
        topic = self._required_string(params, "topic")
        with self.lock:
            offsets = self.storage.consumer_offsets(group_id, topic)
        return {"group_id": group_id, "topic": topic, "offsets": offsets}

    def op_stats(self, params: dict, context: dict) -> dict:
        with self.lock:
            counts = self.storage.counts()
            socket_counts = self.storage.socket_event_counts()
            memory = self.current_state_memory_bytes_locked()
            return {
                "counts": counts,
                "counters": dict(self.counters),
                "socket_events": socket_counts,
                "active_transactions": len(self.active_generations),
                "state_memory_bytes": memory,
                "memory_budget_bytes": self.config.memory_budget_bytes,
            }

    def op_ping(self, params: dict, context: dict) -> dict:
        return {"pong": True, "time": self.now()}

    def recover_all(self, trigger: str = "admin") -> List[dict]:
        events = []
        with self.lock:
            for transaction in self.storage.list_ongoing_transactions():
                events.append(self._finalize_locked(transaction, ABORTED, trigger))
            self._sample_memory_locked()
        return events

    def recover_timed_out(self) -> List[dict]:
        events = []
        now = self.now()
        with self.lock:
            for transaction in self.storage.list_ongoing_transactions():
                idle_seconds = now - float(transaction["last_activity_at"])
                if idle_seconds >= self.config.recovery_timeout_seconds:
                    events.append(
                        self._finalize_locked(transaction, ABORTED, "timeout")
                    )
            self._sample_memory_locked()
        return events

    def record_connection_opened(self, client_id: str, peer: str) -> None:
        with self.lock:
            self.connection_states[client_id] = {
                "peer": peer,
                "opened_at": self.now(),
                "closed_at": None,
                "reset": False,
            }
            self.counters["connections_accepted"] += 1
            self.storage.add_socket_event("accepted", client_id, peer, "", self.now())
            self._sample_memory_locked()

    def record_connection_closed(
        self, client_id: str, reset: bool = False, detail: str = ""
    ) -> None:
        with self.lock:
            state = self.connection_states.get(client_id)
            timestamp = self.now()
            if state is not None:
                state["closed_at"] = timestamp
                state["reset"] = reset
            self.counters["connections_closed"] += 1
            if reset:
                self.counters["connections_reset"] += 1
            kind = "reset" if reset else "closed"
            self.storage.add_socket_event(kind, client_id, "", detail, timestamp)
            self._sample_memory_locked()

    def connection_stats(self) -> dict:
        with self.lock:
            return {
                "counters": dict(self.counters),
                "events": self.storage.socket_event_counts(),
                "active_connections": sum(
                    1 for state in self.connection_states.values() if state.get("closed_at") is None
                ),
            }

    def state_memory_bytes(self) -> int:
        with self.lock:
            return self.current_state_memory_bytes_locked()

    def _end_transaction(self, params: dict, outcome: str, trigger: str) -> dict:
        generation = self._require_generation(params)
        with self.lock:
            transaction = self.storage.get_transaction(generation)
            if transaction is None:
                raise BrokerError(
                    "unknown_transaction", "unknown generation: %s" % generation
                )
            self._check_epoch(transaction, params, optional=True)
            return self._finalize_locked(transaction, outcome, trigger)

    def _finalize_locked(self, transaction, outcome: str, trigger: str) -> dict:
        generation = transaction["generation"]
        state = transaction["state"]
        if state in (COMMITTED, ABORTED):
            if transaction["outcome"] == outcome:
                markers = self._marker_dicts(generation)
                return {
                    "generation": generation,
                    "txn_id": transaction["txn_id"],
                    "epoch": int(transaction["epoch"]),
                    "state": state,
                    "outcome": transaction["outcome"],
                    "markers": markers,
                    "idempotent": True,
                }
            raise BrokerError(
                "transaction_finalized",
                "transaction %s already ended as %s; %s is rejected"
                % (transaction["txn_id"], state, outcome),
                {
                    "generation": generation,
                    "txn_id": transaction["txn_id"],
                    "current_state": state,
                    "requested_outcome": outcome,
                },
            )

        marker_kind = COMMIT_MARKER if outcome == COMMITTED else ABORT_MARKER
        partitions = [
            row["partition"]
            for row in self.storage.conn.execute(
                """
                SELECT DISTINCT partition FROM records
                WHERE generation=? AND kind='DATA' ORDER BY partition ASC
                """,
                (generation,),
            ).fetchall()
        ]
        timestamp = self.now()
        markers = []
        for partition in partitions:
            marker_key = "%s:%s:%s" % (generation, outcome, partition)
            offset = self.storage.append_record(
                topic=self._topic_for_generation(generation),
                partition=partition,
                kind=marker_kind,
                generation=generation,
                txn_id=transaction["txn_id"],
                epoch=int(transaction["epoch"]),
                seq=-1,
                value="",
                marker_key=marker_key,
                now=timestamp,
            )
            markers.append(
                {
                    "topic": self._topic_for_generation(generation),
                    "partition": partition,
                    "offset": offset,
                    "kind": marker_kind,
                }
            )
        new_state = COMMITTED if outcome == COMMITTED else ABORTED
        self.storage.finalize_transaction(
            generation, new_state, outcome, trigger, timestamp
        )
        event = {
            "generation": generation,
            "txn_id": transaction["txn_id"],
            "epoch": int(transaction["epoch"]),
            "outcome": outcome,
            "trigger": trigger,
            "markers": markers,
            "at": timestamp,
        }
        self.storage.add_finalization_event(event, timestamp)
        self.active_generations.discard(generation)
        self._sample_memory_locked()
        return {
            "generation": generation,
            "txn_id": transaction["txn_id"],
            "epoch": int(transaction["epoch"]),
            "state": new_state,
            "outcome": outcome,
            "markers": markers,
            "idempotent": False,
            "recovery_trigger": trigger,
        }

    def _topic_for_generation(self, generation: str) -> str:
        row = self.storage.conn.execute(
            "SELECT topic FROM records WHERE generation=? LIMIT 1", (generation,)
        ).fetchone()
        if row is None:
            return "orders"
        return str(row["topic"])

    def _marker_dicts(self, generation: str) -> List[dict]:
        return [
            {
                "topic": row["topic"],
                "partition": int(row["partition"]),
                "offset": int(row["offset"]),
                "kind": row["kind"],
            }
            for row in self.storage.list_markers(generation)
        ]

    def _require_ongoing_generation(self, generation: str):
        transaction = self.storage.get_transaction(generation)
        if transaction is None:
            raise BrokerError("unknown_transaction", "unknown generation: %s" % generation)
        if transaction["state"] in (COMMITTED, ABORTED):
            raise BrokerError(
                "transaction_finalized",
                "transaction %s is already %s"
                % (transaction["txn_id"], transaction["state"]),
            )
        return transaction

    def _require_generation(self, params: dict) -> str:
        generation = params.get("generation")
        if not generation:
            txn_id = self._required_string(params, "txn_id")
            producer_id = self._required_string(params, "producer_id")
            epoch = int(params.get("epoch", 1))
            transaction = self.storage.get_transaction_by_identity(
                producer_id, txn_id, epoch
            )
            if transaction is None:
                raise BrokerError("unknown_transaction", "missing transaction generation")
            return transaction["generation"]
        return str(generation)

    def _check_epoch(self, transaction, params: dict, optional: bool = False) -> None:
        if "epoch" not in params and optional:
            return
        requested_epoch = int(params.get("epoch", transaction["epoch"]))
        current_epoch = int(transaction["epoch"])
        if requested_epoch < current_epoch:
            raise BrokerError(
                "fenced_epoch",
                "epoch %s is fenced by epoch %s" % (requested_epoch, current_epoch),
            )
        if requested_epoch > current_epoch:
            raise BrokerError(
                "future_epoch",
                "epoch %s is newer than transaction epoch %s"
                % (requested_epoch, current_epoch),
            )

    def _require_partition(self, topic: str, partition: int) -> None:
        count = self.storage.partition_count(topic)
        if count is None:
            raise BrokerError("unknown_topic", "unknown topic: %s" % topic)
        if partition < 0 or partition >= count:
            raise BrokerError(
                "unknown_partition",
                "partition %s outside 0..%s" % (partition, count - 1),
            )

    @staticmethod
    def _required_string(params: dict, key: str) -> str:
        value = params.get(key)
        if not isinstance(value, str) or not value:
            raise BrokerError("invalid_request", "missing string field: %s" % key)
        return value

    def current_state_memory_bytes_locked(self) -> int:
        used = estimate_object_bytes(self.active_generations)
        used += estimate_object_bytes(self.connection_states)
        used += estimate_object_bytes(self.counters)
        return used

    def _sample_memory_locked(self) -> None:
        used = self.current_state_memory_bytes_locked()
        if used > self.max_state_memory_bytes:
            self.max_state_memory_bytes = used
