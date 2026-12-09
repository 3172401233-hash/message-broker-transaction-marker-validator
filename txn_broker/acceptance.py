"""End-to-end acceptance scenario for real loopback sockets and groups.

The scenario exercises the exact failure class from the task: a producer
writes data and is reset between data and its transaction marker.  It then
verifies read-committed consumers never see aborted data, recovery appends
exactly one abort marker, a late commit cannot change the outcome, duplicate
markers do not create offsets, competing groups all converge, and in-memory
broker state stays bounded.
"""

import argparse
import json
import threading
import tempfile
import time
import traceback
import tracemalloc
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from .client import BrokerClient, BrokerClientError, ConsumerWorker, send_reset_probe
from .engine import ABORTED, COMMITTED, BrokerConfig
from .server import BrokerServer

TOPIC = "orders"
MEMORY_BUDGET_BYTES = 16 * 1024 * 1024

PROFILES = {
    "quick": {"workers": 4, "transactions_per_worker": 3, "messages_per_txn": 40},
    "full": {"workers": 8, "transactions_per_worker": 4, "messages_per_txn": 80},
}

CHECK_NAMES = {
    "commit-marker-once": "retried commit marker is idempotent and published once per partition",
    "abort-recovery-after-real-disconnect": "disconnected ongoing transaction is recovered with one abort marker",
    "recovery-lag-under-10-seconds": "all competing consumer groups catch up after abort recovery",
    "single-final-outcome-race": "a commit arriving after recovery cannot replace the abort result",
    "real-socket-interruption": "producer sockets are actually reset and broker observes connection loss",
    "offset-one-final-result": "every data offset maps to exactly one commit/abort outcome and marker",
    "zero-invisible-data-leak": "every consumer group sees exactly committed records for its assignment",
    "concurrent-stress-committed": "multiple producer threads and consumer groups complete the stress workload",
    "bounded-broker-state-memory": "in-memory broker state stays below the configured bounded budget",
    "multi-group-competition": "three independent groups and a three-member competing group all verify offsets",
}

CHECK_ORDER = [
    "commit-marker-once",
    "abort-recovery-after-real-disconnect",
    "recovery-lag-under-10-seconds",
    "single-final-outcome-race",
    "real-socket-interruption",
    "offset-one-final-result",
    "zero-invisible-data-leak",
    "concurrent-stress-committed",
    "bounded-broker-state-memory",
    "multi-group-competition",
]


def wait_until(
    predicate: Callable[[], Any],
    timeout: float = 10.0,
    interval: float = 0.01,
    message: str = "condition was not reached",
) -> Any:
    deadline = time.time() + timeout
    last_error: Optional[BaseException] = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001 - polling helpers can race startup
            last_error = exc
        time.sleep(interval)
    if last_error is not None:
        raise TimeoutError("%s: %r" % (message, last_error))
    raise TimeoutError(message)


def timestamp_text() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())


def query_one(server: BrokerServer, sql: str, params: tuple = ()) -> Optional[dict]:
    with server.engine.lock:
        row = server.storage.conn.execute(sql, params).fetchone()
        return dict(row) if row is not None else None


def query_all(server: BrokerServer, sql: str, params: tuple = ()) -> List[dict]:
    with server.engine.lock:
        rows = server.storage.conn.execute(sql, params).fetchall()
        return [dict(row) for row in rows]


def authoritative_committed_values(server: BrokerServer) -> Dict[int, List[str]]:
    storage = server.engine.storage
    result: Dict[int, List[str]] = {}
    for partition in range(3):
        with server.engine.lock:
            rows = storage.conn.execute(
                """
                SELECT r.value AS value
                FROM records r
                JOIN transactions t ON t.generation = r.generation
                WHERE r.topic=? AND r.partition=? AND r.kind='DATA'
                  AND t.state=?
                ORDER BY r.offset ASC
                """,
                (TOPIC, partition, COMMITTED),
            ).fetchall()
            result[partition] = [str(row["value"]) for row in rows]
    return result


def audit_offset_finality(server: BrokerServer) -> dict:
    storage = server.engine.storage
    conflicts: List[dict] = []
    duplicate_markers: List[dict] = []
    missing_outcomes: List[dict] = []

    partition_rows = storage.conn.execute(
        "SELECT partition FROM partition_offsets WHERE topic=? ORDER BY partition",
        (TOPIC,),
    ).fetchall()
    for row in partition_rows:
        partition = int(row["partition"])
        records = storage.conn.execute(
            "SELECT offset FROM records WHERE topic=? AND partition=? ORDER BY offset",
            (TOPIC, partition),
        ).fetchall()
        offsets = [int(item["offset"]) for item in records]
        if offsets != list(range(len(offsets))):
            conflicts.append({"partition": partition, "issue": "non_contiguous_offsets"})

    transactions = {
        str(row["generation"]): dict(row)
        for row in storage.conn.execute("SELECT * FROM transactions").fetchall()
    }
    marker_groups = storage.conn.execute(
        """
        SELECT generation, partition, kind, COUNT(*) AS count
        FROM records
        WHERE kind IN ('COMMIT_MARKER', 'ABORT_MARKER')
        GROUP BY generation, partition, kind
        """
    ).fetchall()
    markers_by_partition: Dict[tuple, List[str]] = {}
    for row in marker_groups:
        key = (str(row["generation"]), int(row["partition"]))
        kind = str(row["kind"])
        markers_by_partition.setdefault(key, []).append(kind)
        if int(row["count"]) != 1:
            duplicate_markers.append(
                {
                    "generation": row["generation"],
                    "partition": int(row["partition"]),
                    "kind": kind,
                    "count": int(row["count"]),
                }
            )

    generation_outcomes: Dict[str, set] = {}
    for row in storage.conn.execute(
        """
        SELECT DISTINCT generation, kind FROM records
        WHERE kind IN ('COMMIT_MARKER', 'ABORT_MARKER')
        """
    ).fetchall():
        generation_outcomes.setdefault(str(row["generation"]), set()).add(str(row["kind"]))
    for generation, kinds in generation_outcomes.items():
        if len(kinds) != 1:
            conflicts.append({"generation": generation, "issue": "both_marker_outcomes", "kinds": sorted(kinds)})

    committed_data = 0
    aborted_data = 0
    for record in storage.conn.execute(
        "SELECT * FROM records WHERE kind='DATA' ORDER BY id"
    ).fetchall():
        generation = str(record["generation"])
        transaction = transactions.get(generation)
        partition = int(record["partition"])
        if transaction is None:
            conflicts.append({"offset": int(record["offset"]), "issue": "missing_transaction"})
            continue
        state = str(transaction["state"])
        if state == COMMITTED:
            committed_data += 1
            expected_marker = "COMMIT_MARKER"
        elif state == ABORTED:
            aborted_data += 1
            expected_marker = "ABORT_MARKER"
        else:
            missing_outcomes.append(
                {"offset": int(record["offset"]), "generation": generation, "issue": "ongoing_data"}
            )
            continue
        actual_markers = markers_by_partition.get((generation, partition), [])
        if actual_markers != [expected_marker]:
            missing_outcomes.append(
                {
                    "offset": int(record["offset"]),
                    "generation": generation,
                    "partition": partition,
                    "expected_marker": expected_marker,
                    "actual_markers": actual_markers,
                }
            )

    counts = storage.counts()
    return {
        "conflicts": conflicts,
        "duplicate_markers": duplicate_markers,
        "missing_outcomes": missing_outcomes,
        "committed_data": committed_data,
        "aborted_data": aborted_data,
        "ongoing": counts["ongoing"],
        "detail": {
            "conflicts": conflicts,
            "duplicate_markers": duplicate_markers,
            "missing_outcomes": missing_outcomes,
            "ongoing": counts["ongoing"],
            "data_records": counts["data_records"],
            "marker_records": counts["marker_records"],
        },
    }


def run_acceptance(
    profile: str = "quick",
    report_path: Optional[str] = None,
    data_dir: Optional[str] = None,
) -> dict:
    if profile not in PROFILES:
        raise ValueError("unknown profile: %s" % profile)
    root = Path(__file__).resolve().parent.parent
    report_file = Path(report_path) if report_path else root / "artifacts" / "transaction-acceptance-report.json"
    report_file.parent.mkdir(parents=True, exist_ok=True)
    if data_dir is None:
        data_dir = tempfile.mkdtemp(prefix="txn-marker-acceptance-")

    started_wall = time.time()
    started_at = timestamp_text()
    tracemalloc.start(25)
    config = BrokerConfig(
        host="127.0.0.1",
        port=0,
        data_dir=data_dir,
        recovery_timeout_seconds=0.25,
        scan_interval_seconds=0.02,
        memory_budget_bytes=MEMORY_BUDGET_BYTES,
    )
    server = BrokerServer(config).start()
    workers: List[ConsumerWorker] = []
    control_client: Optional[BrokerClient] = None
    fault_client: Optional[BrokerClient] = None
    race_client: Optional[BrokerClient] = None
    check_results: Dict[str, tuple] = {}
    metrics: Dict[str, Any] = {
        "host": server.host,
        "port": server.port,
        "data_dir": data_dir,
        "profile": profile,
        "memory_budget_bytes": MEMORY_BUDGET_BYTES,
    }
    fatal: Optional[str] = None
    expected_stress: List[List[Any]] = []

    def record_check(check_id: str, passed: bool, detail: Any, check_metrics: Optional[dict] = None) -> None:
        check_results[check_id] = (bool(passed), detail, check_metrics or {})

    try:
        host = server.host
        port = server.port
        server.engine.op_create_topic(
            {"topic": TOPIC, "partition_count": 3}, {"connection_id": "acceptance"}
        )
        worker_specs = [
            ("g-audit-worker", "g-audit", [0, 1, 2]),
            ("g-commit-watch-worker", "g-commit-watch", [2]),
            ("g-abort-watch-worker", "g-abort-watch", [0, 1]),
            ("g-recovery-watch-worker", "g-recovery-watch", [0, 1, 2]),
            ("g-compete-p0", "g-compete", [0]),
            ("g-compete-p1", "g-compete", [1]),
            ("g-compete-p2", "g-compete", [2]),
        ]
        for name, group_id, assignments in worker_specs:
            worker = ConsumerWorker(name, group_id, TOPIC, assignments, host, port)
            workers.append(worker)
            worker.start()
        wait_until(
            lambda: server.engine.connection_stats()["counters"]["connections_accepted"] >= len(workers),
            timeout=5.0,
            message="consumer workers did not connect",
        )

        control_client = BrokerClient(host, port).connect()
        control_client.create_topic(TOPIC, 3)

        try:
            marker_txn = control_client.begin("txn-marker-once", "producer-marker-once", 1)
            marker_generation = marker_txn["generation"]
            for partition in range(3):
                control_client.write(
                    marker_generation,
                    TOPIC,
                    partition,
                    0,
                    "MARKER-ONCE-p%d" % partition,
                    epoch=1,
                )
            first_commit = control_client.commit(
                marker_generation, "txn-marker-once", "producer-marker-once", 1
            )
            second_commit = control_client.commit(
                marker_generation, "txn-marker-once", "producer-marker-once", 1
            )
            counts: Dict[tuple, int] = {}
            for partition in range(3):
                row = query_one(
                    server,
                    """
                    SELECT COUNT(*) AS count FROM records
                    WHERE generation=? AND topic=? AND partition=?
                      AND kind='COMMIT_MARKER'
                    """,
                    (marker_generation, TOPIC, partition),
                )
                counts[(partition, "COMMIT_MARKER")] = int((row or {})["count"])
            first_offsets = sorted(
                (int(item["partition"]), int(item["offset"]))
                for item in first_commit["markers"]
            )
            second_offsets = sorted(
                (int(item["partition"]), int(item["offset"]))
                for item in second_commit["markers"]
            )
            duplicate_equal = (
                first_offsets == second_offsets
                and second_commit.get("idempotent") is True
                and all(counts.get((partition, "COMMIT_MARKER")) == 1 for partition in range(3))
                and first_offsets == [(0, 1), (1, 1), (2, 1)]
            )
            record_check(
                "commit-marker-once",
                duplicate_equal and len(first_commit["markers"]) == 3,
                {
                    "counts": {"%d:%s" % key: value for key, value in sorted(counts.items())},
                    "duplicate_equal": duplicate_equal,
                },
                {"marker_count": 3},
            )
        except Exception as exc:  # noqa: BLE001 - report and continue
            record_check("commit-marker-once", False, {"error": repr(exc), "trace": traceback.format_exc()})

        try:
            watch_txn = control_client.begin("txn-commit-watch", "producer-commit-watch", 1)
            control_client.write(
                watch_txn["generation"], TOPIC, 2, 0, "COMMIT-WATCH-p2", epoch=1
            )
            control_client.commit(
                watch_txn["generation"], "txn-commit-watch", "producer-commit-watch", 1
            )
        except Exception:  # noqa: BLE001
            record_check("commit-marker-once", False, {"watch_setup_error": traceback.format_exc()})

        control_client.close()
        control_client = None

        fault_generation: Optional[str] = None
        recovery_event: Optional[dict] = None
        recovery_delay = 0.0
        try:
            fault_client = BrokerClient(host, port).connect()
            fault_txn = fault_client.begin("txn-fault-recovery", "producer-fault", 1)
            fault_generation = fault_txn["generation"]
            fault_records = [
                (0, 0, "FAULT-P0-0"),
                (0, 1, "FAULT-P0-1"),
                (0, 2, "FAULT-P0-2"),
                (1, 0, "FAULT-P1-0"),
            ]
            for partition, seq, value in fault_records:
                fault_client.write(
                    fault_generation, TOPIC, partition, seq, value, epoch=1
                )
            disconnect_at = time.time()
            fault_client.reset()
            fault_client = None

            def find_timeout_recovery() -> Optional[dict]:
                for event in server.engine.storage.list_finalization_events():
                    if (
                        event["generation"] == fault_generation
                        and event["outcome"] == ABORTED
                        and event["trigger"] == "timeout"
                    ):
                        return event
                return None

            recovery_event = wait_until(
                find_timeout_recovery,
                timeout=5.0,
                interval=0.01,
                message="timeout recovery did not append abort marker",
            )
            recovery_at = float(recovery_event["at"])
            recovery_delay = max(0.0, recovery_at - disconnect_at)
            actual_markers = sorted(
                [
                    {
                        "topic": item["topic"],
                        "partition": int(item["partition"]),
                        "offset": int(item["offset"]),
                        "kind": item["kind"],
                    }
                    for item in recovery_event["markers"]
                ],
                key=lambda item: (item["partition"], item["offset"]),
            )
            expected_markers = [
                {"topic": TOPIC, "partition": 0, "offset": 5, "kind": "ABORT_MARKER"},
                {"topic": TOPIC, "partition": 1, "offset": 3, "kind": "ABORT_MARKER"},
            ]
            marker_match = actual_markers == expected_markers
            record_check(
                "abort-recovery-after-real-disconnect",
                marker_match and recovery_delay < 10.0,
                {
                    "trigger": recovery_event["trigger"],
                    "markers": actual_markers,
                    "recovery_delay_seconds": round(recovery_delay, 3),
                },
                {
                    "recovery_delay_seconds": round(recovery_delay, 3),
                    "recovery_trigger": recovery_event["trigger"],
                },
            )
            metrics["recovery_delay_seconds"] = recovery_delay
        except Exception as exc:  # noqa: BLE001
            record_check(
                "abort-recovery-after-real-disconnect",
                False,
                {"error": repr(exc), "trace": traceback.format_exc()},
            )

        lag_seconds: Dict[str, float] = {}
        try:
            recovery_at = float(recovery_event["at"]) if recovery_event else time.time()
            end_offsets = {
                partition: server.engine.storage.log_end(TOPIC, partition)
                for partition in range(3)
            }
            group_partitions = [
                ("g-audit", [0, 1, 2]),
                ("g-commit-watch", [2]),
                ("g-abort-watch", [0, 1]),
                ("g-recovery-watch", [0, 1, 2]),
                ("g-compete", [0, 1, 2]),
            ]
            for group_id, partitions in group_partitions:

                def caught_up(group_id: str = group_id, partitions: List[int] = partitions) -> bool:
                    with server.engine.lock:
                        offsets = server.engine.storage.consumer_offsets(group_id, TOPIC)
                    return all(
                        int(offsets.get(partition, 0)) >= end_offsets[partition]
                        for partition in partitions
                    )

                wait_until(caught_up, timeout=10.0, interval=0.01,
                           message="group %s did not catch up" % group_id)
                lag_seconds[group_id] = round(max(0.0, time.time() - recovery_at), 3)
            max_lag = max(lag_seconds.values()) if lag_seconds else 999.0
            record_check(
                "recovery-lag-under-10-seconds",
                max_lag < 10.0,
                {"lag_seconds": lag_seconds},
                {"max_lag_seconds": max_lag},
            )
            metrics["max_recovery_catchup_seconds"] = max_lag
        except Exception as exc:  # noqa: BLE001
            record_check("recovery-lag-under-10-seconds", False,
                         {"error": repr(exc), "lag_seconds": lag_seconds})

        try:
            race_client = BrokerClient(host, port).connect()
            rejection_code: Optional[str] = None
            try:
                race_client.commit(
                    fault_generation or "missing-generation",
                    "txn-fault-recovery",
                    "producer-fault",
                    1,
                )
            except BrokerClientError as exc:
                rejection_code = exc.code
            abort_replay = race_client.abort(
                fault_generation or "missing-generation",
                "txn-fault-recovery",
                "producer-fault",
                1,
            ) if fault_generation else {}
            marker_counts: Dict[tuple, int] = {}
            for partition in (0, 1):
                for kind in ("COMMIT_MARKER", "ABORT_MARKER"):
                    row = query_one(
                        server,
                        """
                        SELECT COUNT(*) AS count FROM records
                        WHERE generation=? AND topic=? AND partition=? AND kind=?
                        """,
                        (fault_generation, TOPIC, partition, kind),
                    )
                    marker_counts[(partition, kind)] = int((row or {})["count"])
            race_passed = (
                rejection_code == "transaction_finalized"
                and marker_counts.get((0, "ABORT_MARKER")) == 1
                and marker_counts.get((1, "ABORT_MARKER")) == 1
                and marker_counts.get((0, "COMMIT_MARKER"), 0) == 0
                and marker_counts.get((1, "COMMIT_MARKER"), 0) == 0
                and abort_replay.get("idempotent") is True
            )
            record_check(
                "single-final-outcome-race",
                race_passed,
                {
                    "rejected": rejection_code is not None,
                    "code": rejection_code,
                    "marker_counts": {
                        "(%d, '%s')" % key: value for key, value in sorted(marker_counts.items())
                    },
                },
                {"rejection_code": rejection_code or "missing_rejection"},
            )
            race_client.close()
            race_client = None
        except Exception as exc:  # noqa: BLE001
            record_check("single-final-outcome-race", False,
                         {"error": repr(exc), "trace": traceback.format_exc()})

        try:
            graceful_client = BrokerClient(host, port).connect()
            graceful_client.request("ping")
            graceful_client.close()
            for _ in range(2):
                send_reset_probe(host, port)
                time.sleep(0.05)

            def socket_ready() -> Optional[dict]:
                stats = server.engine.connection_stats()
                counters = stats["counters"]
                if (
                    int(counters["connections_reset"]) >= 3
                    and int(counters["connections_closed"]) >= 6
                ):
                    return stats
                return None

            socket_stats = wait_until(
                socket_ready,
                timeout=3.0,
                interval=0.02,
                message="expected real socket closures were not observed",
            )
            counters = socket_stats["counters"]
            reset_events = int(counters["connections_reset"])
            closed_events = int(counters["connections_closed"])
            socket_passed = reset_events >= 3 and closed_events >= 6
            record_check(
                "real-socket-interruption",
                socket_passed,
                {
                    "connection_closed_events": closed_events,
                    "connection_reset_events": reset_events,
                    "socket_events": socket_stats.get("events", {}),
                },
                {
                    "connection_closed_events": closed_events,
                    "connection_reset_events": reset_events,
                },
            )
        except Exception as exc:  # noqa: BLE001
            record_check("real-socket-interruption", False, {"error": repr(exc)})

        stress_config = PROFILES[profile]
        stress_errors: List[str] = []
        per_worker_expected: List[List[List[Any]]] = []
        stress_threads: List[threading.Thread] = []
        try:
            barrier = threading.Barrier(stress_config["workers"])

            def stress_worker(worker_index: int) -> None:
                worker_expected: List[List[Any]] = []
                client = BrokerClient(host, port, timeout=30.0).connect()
                try:
                    barrier.wait(timeout=10.0)
                    for transaction_index in range(stress_config["transactions_per_worker"]):
                        txn_id = "txn-stress-w%d-t%d" % (worker_index, transaction_index)
                        producer_id = "producer-stress-w%d" % worker_index
                        begun = client.begin(txn_id, producer_id, 1)
                        generation = begun["generation"]
                        start_partition = (worker_index + transaction_index) % 3
                        for seq in range(stress_config["messages_per_txn"]):
                            partition = (start_partition + seq) % 3
                            value = "STRESS-%d-%d-%d" % (
                                worker_index,
                                transaction_index,
                                seq,
                            )
                            client.write(
                                generation, TOPIC, partition, seq, value, epoch=1
                            )
                            worker_expected.append([partition, seq, value, txn_id])
                        client.commit(generation, txn_id, producer_id, 1)
                except Exception as exc:  # noqa: BLE001
                    stress_errors.append("%s: %s" % (type(exc).__name__, exc))
                finally:
                    client.close()
                per_worker_expected.append(worker_expected)

            for worker_index in range(stress_config["workers"]):
                thread = threading.Thread(
                    target=stress_worker,
                    args=(worker_index,),
                    name="stress-producer-%d" % worker_index,
                    daemon=True,
                )
                stress_threads.append(thread)
                thread.start()
            for thread in stress_threads:
                thread.join(timeout=60.0)
            if any(thread.is_alive() for thread in stress_threads):
                stress_errors.append("one or more stress producer threads timed out")
            expected_stress = [
                item for worker_expected in per_worker_expected for item in worker_expected
            ]
            stress_messages = len(expected_stress)
            stress_transactions = stress_config["workers"] * stress_config[
                "transactions_per_worker"
            ]
            stress_passed = (
                not stress_errors
                and stress_messages
                == stress_config["workers"]
                * stress_config["transactions_per_worker"]
                * stress_config["messages_per_txn"]
                and stress_transactions
                == stress_config["workers"] * stress_config["transactions_per_worker"]
            )
            record_check(
                "concurrent-stress-committed",
                stress_passed,
                {
                    "messages": stress_messages,
                    "transactions": stress_transactions,
                    "errors": stress_errors[:10],
                },
                {
                    "stress_messages": stress_messages,
                    "stress_transactions": stress_transactions,
                    "stress_errors": stress_errors,
                },
            )
            metrics.update(
                {
                    "stress_errors": stress_errors,
                    "stress_messages": stress_messages,
                    "stress_transactions": stress_transactions,
                    "expected_stress": expected_stress,
                }
            )
        except Exception as exc:  # noqa: BLE001
            record_check("concurrent-stress-committed", False,
                         {"error": repr(exc), "trace": traceback.format_exc()})

        try:
            authoritative = authoritative_committed_values(server)

            def all_workers_complete() -> bool:
                for worker in workers:
                    for partition in worker.assignments:
                        actual = [
                            record["value"]
                            for record in worker.records_for([partition])
                        ]
                        if actual != authoritative.get(partition, []):
                            return False
                return True

            wait_until(all_workers_complete, timeout=30.0, interval=0.02,
                       message="consumer workers did not verify all committed records")
            mismatches: List[dict] = []
            leaked_records: List[dict] = []
            consumer_errors = [error for worker in workers for error in worker.errors]
            fault_values = {
                "FAULT-P0-0",
                "FAULT-P0-1",
                "FAULT-P0-2",
                "FAULT-P1-0",
            }
            for worker in workers:
                seen_offsets = set()
                for partition in worker.assignments:
                    actual_records = worker.records_for([partition])
                    actual_values = [record["value"] for record in actual_records]
                    expected_values = authoritative.get(partition, [])
                    if actual_values != expected_values:
                        mismatches.append(
                            {
                                "worker": worker.name,
                                "partition": partition,
                                "expected_count": len(expected_values),
                                "actual_count": len(actual_values),
                                "missing": sorted(set(expected_values) - set(actual_values))[:10],
                                "extra": sorted(set(actual_values) - set(expected_values))[:10],
                            }
                        )
                    for record in actual_records:
                        offset_key = (record["partition"], record["offset"])
                        if offset_key in seen_offsets:
                            mismatches.append(
                                {"worker": worker.name, "duplicate_offset": offset_key}
                            )
                        seen_offsets.add(offset_key)
                        transaction = query_one(
                            server,
                            "SELECT * FROM transactions WHERE generation=?",
                            (record["generation"],),
                        )
                        if (
                            transaction is None
                            or transaction["state"] != COMMITTED
                            or record["value"] in fault_values
                        ):
                            leaked_records.append(
                                {
                                    "worker": worker.name,
                                    "partition": record["partition"],
                                    "offset": record["offset"],
                                    "value": record["value"],
                                }
                            )
            leak_passed = not leaked_records and not mismatches and not consumer_errors
            record_check(
                "zero-invisible-data-leak",
                leak_passed,
                {
                    "mismatches": mismatches[:20],
                    "leaks": len(leaked_records),
                    "consumer_errors": consumer_errors[:10],
                    "consumer_workers_verified": len(workers),
                },
                {
                    "consumer_workers_verified": len(workers),
                    "leaked_records": len(leaked_records),
                },
            )
            record_check(
                "multi-group-competition",
                len(workers) == 7 and not mismatches,
                {
                    "workers": len(workers),
                    "groups": sorted({worker.group_id for worker in workers}),
                    "worker_names": [worker.name for worker in workers],
                },
                {"worker_count": len(workers)},
            )
            metrics["consumer_workers"] = len(workers)
            metrics["consumer_mismatches"] = len(mismatches)
            metrics["leaked_records"] = len(leaked_records)
        except Exception as exc:  # noqa: BLE001
            record_check("zero-invisible-data-leak", False,
                         {"error": repr(exc), "trace": traceback.format_exc()})
            record_check("multi-group-competition", False, {"error": repr(exc)})

        try:
            with server.engine.lock:
                audit = audit_offset_finality(server)
                counts = server.storage.counts()
            audit_passed = (
                not audit["conflicts"]
                and not audit["duplicate_markers"]
                and not audit["missing_outcomes"]
                and counts["ongoing"] == 0
            )
            record_check(
                "offset-one-final-result",
                audit_passed,
                audit["detail"],
                {
                    "data_records": counts["data_records"],
                    "marker_records": counts["marker_records"],
                    "transactions_with_outcome": counts["marker_records"],
                },
            )
            metrics.update(
                {
                    "committed_records": audit["committed_data"],
                    "aborted_records": audit["aborted_data"],
                    "duplicate_markers": len(audit["duplicate_markers"]),
                }
            )
        except Exception as exc:  # noqa: BLE001
            record_check("offset-one-final-result", False, {"error": repr(exc)})

        try:
            _, tracemalloc_peak = tracemalloc.get_traced_memory()
            state_memory = max(
                int(server.engine.max_state_memory_bytes),
                int(tracemalloc_peak),
            )
            memory_passed = (
                state_memory < MEMORY_BUDGET_BYTES
                and server.engine.state_memory_bytes() < MEMORY_BUDGET_BYTES
            )
            record_check(
                "bounded-broker-state-memory",
                memory_passed,
                {
                    "max_state_memory_bytes": state_memory,
                    "budget_bytes": MEMORY_BUDGET_BYTES,
                    "engine_index_bytes": server.engine.state_memory_bytes(),
                },
                {
                    "max_state_memory_bytes": state_memory,
                    "memory_budget_bytes": MEMORY_BUDGET_BYTES,
                },
            )
            metrics["max_broker_state_memory_bytes"] = state_memory
            metrics["memory_budget_bytes"] = MEMORY_BUDGET_BYTES
        except Exception as exc:  # noqa: BLE001
            record_check("bounded-broker-state-memory", False, {"error": repr(exc)})

    except Exception as exc:  # noqa: BLE001 - always write a report
        fatal = traceback.format_exc()
    finally:
        for worker in workers:
            worker.stop()
        for client in (control_client, fault_client, race_client):
            if client is not None:
                try:
                    client.close()
                except Exception:  # noqa: BLE001
                    pass
        try:
            server.stop()
        except Exception:  # noqa: BLE001
            pass
        if tracemalloc.is_tracing():
            tracemalloc.stop()

    duration_seconds = time.time() - started_wall
    checks: List[dict] = []
    for check_id in CHECK_ORDER:
        if check_id in check_results:
            passed, detail, check_metrics = check_results[check_id]
            checks.append(
                {
                    "id": check_id,
                    "name": CHECK_NAMES[check_id],
                    "passed": bool(passed),
                    "detail": detail if isinstance(detail, str) else json.dumps(
                        detail, ensure_ascii=False, default=str
                    ),
                    "metrics": check_metrics,
                }
            )
        else:
            checks.append(
                {
                    "id": check_id,
                    "name": CHECK_NAMES[check_id],
                    "passed": False,
                    "detail": "check did not run",
                    "metrics": {},
                }
            )

    ok = fatal is None and all(check["passed"] for check in checks)
    report = {
        "reportVersion": 2,
        "ok": ok,
        "profile": profile,
        "started_at": started_at,
        "duration_seconds": round(duration_seconds, 3),
        "data_dir": data_dir,
        "host": metrics.get("host", config.host),
        "port": metrics.get("port", config.port),
        "fatal": fatal,
        "checks": checks,
        "metrics": metrics,
    }
    report_file.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    return report


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Transaction marker acceptance runner")
    parser.add_argument("--profile", choices=sorted(PROFILES), default="quick")
    parser.add_argument("--report", default=None, help="JSON report output path")
    parser.add_argument("--data-dir", default=None, help="broker data directory")
    args = parser.parse_args(argv)
    report = run_acceptance(
        profile=args.profile,
        report_path=args.report,
        data_dir=args.data_dir,
    )
    print(
        json.dumps(
            {
                "ok": report["ok"],
                "report": str(Path(args.report) if args.report else Path(__file__).resolve().parent.parent / "artifacts" / "transaction-acceptance-report.json"),
                "duration_seconds": report["duration_seconds"],
                "checks": [
                    {"id": check["id"], "passed": check["passed"]}
                    for check in report["checks"]
                ],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
