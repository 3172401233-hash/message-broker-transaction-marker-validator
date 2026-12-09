"""SQLite-backed authoritative log and transaction metadata."""

import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, List, Optional


class BrokerStorage:
    def __init__(self, data_dir: str):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "broker.sqlite3"
        self.conn = sqlite3.connect(
            str(self.db_path), check_same_thread=False, timeout=30.0
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=30000")
        self.conn.execute("PRAGMA cache_size=-2048")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._initialize_schema()

    def _initialize_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS topics (
                topic TEXT PRIMARY KEY,
                partition_count INTEGER NOT NULL,
                created_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS partition_offsets (
                topic TEXT NOT NULL,
                partition INTEGER NOT NULL,
                next_offset INTEGER NOT NULL,
                PRIMARY KEY (topic, partition)
            );

            CREATE TABLE IF NOT EXISTS transactions (
                generation TEXT PRIMARY KEY,
                txn_id TEXT NOT NULL,
                producer_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                state TEXT NOT NULL,
                outcome TEXT,
                connection_id TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                last_activity_at REAL NOT NULL,
                finalized_at REAL,
                trigger TEXT,
                UNIQUE (producer_id, txn_id, epoch)
            );

            CREATE INDEX IF NOT EXISTS idx_transactions_identity
                ON transactions(producer_id, txn_id, epoch);
            CREATE INDEX IF NOT EXISTS idx_transactions_state
                ON transactions(state, last_activity_at);

            CREATE TABLE IF NOT EXISTS records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                topic TEXT NOT NULL,
                partition INTEGER NOT NULL,
                offset INTEGER NOT NULL,
                kind TEXT NOT NULL,
                generation TEXT NOT NULL,
                txn_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                value TEXT NOT NULL DEFAULT '',
                marker_key TEXT UNIQUE,
                created_at REAL NOT NULL,
                UNIQUE (topic, partition, offset)
            );

            CREATE INDEX IF NOT EXISTS idx_records_read
                ON records(topic, partition, offset);
            CREATE INDEX IF NOT EXISTS idx_records_generation
                ON records(generation, kind);

            CREATE TABLE IF NOT EXISTS consumer_offsets (
                group_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                partition INTEGER NOT NULL,
                committed_offset INTEGER NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (group_id, topic, partition)
            );

            CREATE TABLE IF NOT EXISTS socket_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                client_id TEXT,
                peer TEXT,
                detail TEXT,
                created_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS finalization_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                generation TEXT NOT NULL,
                txn_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                trigger TEXT NOT NULL,
                markers_json TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
        self.conn.commit()
        self.conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', '2')"
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def create_topic(self, topic: str, partition_count: int, now: float) -> None:
        if partition_count < 1:
            raise ValueError("partition_count must be positive")
        existing = self.conn.execute(
            "SELECT partition_count FROM topics WHERE topic=?", (topic,)
        ).fetchone()
        if existing is not None:
            if int(existing["partition_count"]) != partition_count:
                raise ValueError("topic partition count mismatch")
            return
        self.conn.execute(
            "INSERT INTO topics(topic, partition_count, created_at) VALUES (?, ?, ?)",
            (topic, partition_count, now),
        )
        for partition in range(partition_count):
            self.conn.execute(
                """
                INSERT OR IGNORE INTO partition_offsets(topic, partition, next_offset)
                VALUES (?, ?, 0)
                """,
                (topic, partition),
            )
        self.conn.commit()

    def partition_count(self, topic: str) -> Optional[int]:
        row = self.conn.execute(
            "SELECT partition_count FROM topics WHERE topic=?", (topic,)
        ).fetchone()
        return None if row is None else int(row["partition_count"])

    def append_record(
        self,
        *,
        topic: str,
        partition: int,
        kind: str,
        generation: str,
        txn_id: str,
        epoch: int,
        seq: int,
        value: str = "",
        marker_key: Optional[str] = None,
        now: Optional[float] = None,
    ) -> int:
        timestamp = time.time() if now is None else now
        offset_row = self.conn.execute(
            """
            SELECT next_offset FROM partition_offsets
            WHERE topic=? AND partition=?
            """,
            (topic, partition),
        ).fetchone()
        if offset_row is None:
            raise KeyError("unknown partition")
        offset = int(offset_row["next_offset"])
        self.conn.execute(
            """
            UPDATE partition_offsets SET next_offset = next_offset + 1
            WHERE topic=? AND partition=?
            """,
            (topic, partition),
        )
        self.conn.execute(
            """
            INSERT INTO records(
                topic, partition, offset, kind, generation, txn_id, epoch,
                seq, value, marker_key, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                topic,
                partition,
                offset,
                kind,
                generation,
                txn_id,
                epoch,
                seq,
                value,
                marker_key,
                timestamp,
            ),
        )
        self.conn.commit()
        return offset

    def log_end(self, topic: str, partition: int) -> int:
        row = self.conn.execute(
            "SELECT next_offset FROM partition_offsets WHERE topic=? AND partition=?",
            (topic, partition),
        ).fetchone()
        return 0 if row is None else int(row["next_offset"])

    def last_stable_offset(self, topic: str, partition: int) -> int:
        row = self.conn.execute(
            """
            SELECT MIN(r.offset) AS lso
            FROM records r
            JOIN transactions t ON t.generation = r.generation
            WHERE r.topic=? AND r.partition=?
              AND r.kind='DATA' AND t.state='ONGOING'
            """,
            (topic, partition),
        ).fetchone()
        return self.log_end(topic, partition) if row["lso"] is None else int(row["lso"])

    def insert_transaction(self, data: Dict[str, Any]) -> None:
        self.conn.execute(
            """
            INSERT INTO transactions(
                generation, txn_id, producer_id, epoch, state, outcome,
                connection_id, created_at, updated_at, last_activity_at,
                finalized_at, trigger
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                data["generation"],
                data["txn_id"],
                data["producer_id"],
                int(data["epoch"]),
                data["state"],
                data.get("outcome"),
                data.get("connection_id"),
                data["created_at"],
                data["updated_at"],
                data["last_activity_at"],
                data.get("finalized_at"),
                data.get("trigger"),
            ),
        )
        self.conn.commit()

    def get_transaction(self, generation: str) -> Optional[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM transactions WHERE generation=?", (generation,)
        ).fetchone()

    def get_transaction_by_identity(
        self, producer_id: str, txn_id: str, epoch: int
    ) -> Optional[sqlite3.Row]:
        return self.conn.execute(
            """
            SELECT * FROM transactions
            WHERE producer_id=? AND txn_id=? AND epoch=?
            """,
            (producer_id, txn_id, int(epoch)),
        ).fetchone()

    def max_epoch(self, producer_id: str, txn_id: str) -> int:
        row = self.conn.execute(
            """
            SELECT COALESCE(MAX(epoch), -1) AS max_epoch
            FROM transactions WHERE producer_id=? AND txn_id=?
            """,
            (producer_id, txn_id),
        ).fetchone()
        return int(row["max_epoch"])

    def touch_transaction(self, generation: str, now: float) -> None:
        self.conn.execute(
            "UPDATE transactions SET updated_at=?, last_activity_at=? WHERE generation=?",
            (now, now, generation),
        )
        self.conn.commit()

    def finalize_transaction(
        self,
        generation: str,
        state: str,
        outcome: str,
        trigger: str,
        now: float,
    ) -> None:
        self.conn.execute(
            """
            UPDATE transactions
            SET state=?, outcome=?, trigger=?, finalized_at=?, updated_at=?,
                last_activity_at=?
            WHERE generation=?
            """,
            (state, outcome, trigger, now, now, now, generation),
        )
        self.conn.commit()

    def list_ongoing_transactions(self) -> List[sqlite3.Row]:
        return list(
            self.conn.execute(
                """
                SELECT * FROM transactions
                WHERE state='ONGOING'
                ORDER BY txn_id ASC, epoch ASC, generation ASC
                """
            ).fetchall()
        )

    def list_records_for_poll(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        end_offset: int,
        limit: int,
    ) -> List[sqlite3.Row]:
        return list(
            self.conn.execute(
                """
                SELECT r.*, t.state AS txn_state, t.outcome AS txn_outcome
                FROM records r
                LEFT JOIN transactions t ON t.generation = r.generation
                WHERE r.topic=? AND r.partition=?
                  AND r.offset>=? AND r.offset<?
                ORDER BY r.offset ASC
                LIMIT ?
                """,
                (topic, partition, int(start_offset), int(end_offset), int(limit)),
            ).fetchall()
        )

    def list_markers(self, generation: str) -> List[sqlite3.Row]:
        return list(
            self.conn.execute(
                """
                SELECT * FROM records
                WHERE generation=? AND kind IN ('COMMIT_MARKER', 'ABORT_MARKER')
                ORDER BY topic ASC, partition ASC, offset ASC
                """,
                (generation,),
            ).fetchall()
        )

    def add_finalization_event(self, event: Dict[str, Any], now: float) -> int:
        cursor = self.conn.execute(
            """
            INSERT INTO finalization_events(
                generation, txn_id, epoch, outcome, trigger, markers_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event["generation"],
                event["txn_id"],
                int(event["epoch"]),
                event["outcome"],
                event["trigger"],
                json.dumps(event["markers"], ensure_ascii=False, sort_keys=True),
                now,
            ),
        )
        self.conn.commit()
        return int(cursor.lastrowid)

    def list_finalization_events(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM finalization_events ORDER BY id ASC"
        ).fetchall()
        events = []
        for row in rows:
            event = dict(row)
            event["markers"] = json.loads(event.pop("markers_json"))
            event["at"] = event.get("created_at")
            events.append(event)
        return events

    def set_consumer_offset(
        self, group_id: str, topic: str, partition: int, offset: int, now: float
    ) -> None:
        self.conn.execute(
            """
            INSERT OR REPLACE INTO consumer_offsets(
                group_id, topic, partition, committed_offset, updated_at
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (group_id, topic, partition, int(offset), now),
        )
        self.conn.commit()

    def consumer_offsets(self, group_id: str, topic: str) -> Dict[int, int]:
        rows = self.conn.execute(
            """
            SELECT partition, committed_offset FROM consumer_offsets
            WHERE group_id=? AND topic=?
            """,
            (group_id, topic),
        ).fetchall()
        return {int(row["partition"]): int(row["committed_offset"]) for row in rows}

    def add_socket_event(
        self, kind: str, client_id: Optional[str], peer: str, detail: str, now: float
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO socket_events(kind, client_id, peer, detail, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (kind, client_id, peer, detail, now),
        )
        self.conn.commit()

    def socket_event_counts(self) -> Dict[str, int]:
        rows = self.conn.execute(
            "SELECT kind, COUNT(*) AS count FROM socket_events GROUP BY kind"
        ).fetchall()
        return {str(row["kind"]): int(row["count"]) for row in rows}

    def counts(self) -> Dict[str, int]:
        data = self.conn.execute(
            "SELECT COUNT(*) AS count FROM records WHERE kind='DATA'"
        ).fetchone()["count"]
        markers = self.conn.execute(
            "SELECT COUNT(*) AS count FROM records WHERE kind IN ('COMMIT_MARKER','ABORT_MARKER')"
        ).fetchone()["count"]
        ongoing = self.conn.execute(
            "SELECT COUNT(*) AS count FROM transactions WHERE state='ONGOING'"
        ).fetchone()["count"]
        return {"data_records": int(data), "marker_records": int(markers), "ongoing": int(ongoing)}
