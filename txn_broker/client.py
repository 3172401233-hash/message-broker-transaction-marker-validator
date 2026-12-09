"""Synchronous loopback clients and consumer helpers."""

import socket
import struct
import threading
import uuid
from typing import Any, Dict, List, Optional

from .errors import BrokerClientError
from .protocol import read_message, send_message


class BrokerClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 0, timeout: float = 10.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.client_id = uuid.uuid4().hex
        self._lock = threading.RLock()
        self._socket: Optional[socket.socket] = None

    def connect(self) -> "BrokerClient":
        with self._lock:
            if self._socket is None:
                sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                self._socket = sock
            return self

    def request(self, operation: str, params: Optional[Dict[str, Any]] = None) -> dict:
        with self._lock:
            if self._socket is None:
                self.connect()
            assert self._socket is not None
            request_id = uuid.uuid4().hex
            send_message(
                self._socket,
                {"request_id": request_id, "op": operation, "params": params or {}},
            )
            response = read_message(self._socket)
            if not response.get("ok", False):
                error = response.get("error") or {}
                raise BrokerClientError(
                    str(error.get("code", "client_error")),
                    str(error.get("message", "broker request failed")),
                    error.get("details") or {},
                )
            result = response.get("result")
            return result if isinstance(result, dict) else {}

    def close(self) -> None:
        with self._lock:
            if self._socket is None:
                return
            try:
                self._socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._socket.close()
            finally:
                self._socket = None

    def reset(self) -> None:
        """Close with SO_LINGER=0 so the local socket sends a real RST."""
        with self._lock:
            if self._socket is None:
                return
            try:
                self._socket.setsockopt(
                    socket.SOL_SOCKET,
                    socket.SO_LINGER,
                    struct.pack("ii", 1, 0),
                )
            except OSError:
                pass
            try:
                self._socket.close()
            finally:
                self._socket = None

    def __enter__(self) -> "BrokerClient":
        return self.connect()

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def create_topic(self, topic: str, partition_count: int = 3) -> dict:
        return self.request(
            "create_topic",
            {"topic": topic, "partition_count": partition_count},
        )

    def begin(
        self, txn_id: str, producer_id: str, epoch: int = 1
    ) -> dict:
        return self.request(
            "begin",
            {
                "txn_id": txn_id,
                "producer_id": producer_id,
                "epoch": epoch,
            },
        )

    def write(
        self,
        generation: str,
        topic: str,
        partition: int,
        seq: int,
        value: str,
        epoch: Optional[int] = None,
    ) -> dict:
        params = {
            "generation": generation,
            "topic": topic,
            "partition": partition,
            "seq": seq,
            "value": value,
        }
        if epoch is not None:
            params["epoch"] = epoch
        return self.request("write", params)

    def commit(
        self,
        generation: str,
        txn_id: Optional[str] = None,
        producer_id: Optional[str] = None,
        epoch: Optional[int] = None,
    ) -> dict:
        params: Dict[str, Any] = {"generation": generation}
        if txn_id is not None:
            params["txn_id"] = txn_id
        if producer_id is not None:
            params["producer_id"] = producer_id
        if epoch is not None:
            params["epoch"] = epoch
        return self.request("commit", params)

    def abort(
        self,
        generation: str,
        txn_id: Optional[str] = None,
        producer_id: Optional[str] = None,
        epoch: Optional[int] = None,
    ) -> dict:
        params: Dict[str, Any] = {"generation": generation}
        if txn_id is not None:
            params["txn_id"] = txn_id
        if producer_id is not None:
            params["producer_id"] = producer_id
        if epoch is not None:
            params["epoch"] = epoch
        return self.request("abort", params)

    def recover(self, trigger: str = "admin") -> dict:
        return self.request("recover", {"trigger": trigger})

    def poll(
        self,
        group_id: str,
        topic: str,
        partition: int,
        offset: int,
        max_records: int = 200,
    ) -> dict:
        return self.request(
            "poll",
            {
                "group_id": group_id,
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "max_records": max_records,
            },
        )

    def commit_offsets(
        self, group_id: str, topic: str, offsets: Dict[int, int]
    ) -> dict:
        return self.request(
            "commit_offsets",
            {
                "group_id": group_id,
                "topic": topic,
                "offsets": {str(partition): offset for partition, offset in offsets.items()},
            },
        )

    def group_offsets(self, group_id: str, topic: str) -> dict:
        return self.request(
            "group_offsets", {"group_id": group_id, "topic": topic}
        )

    def stats(self) -> dict:
        return self.request("stats")


def send_reset_probe(host: str, port: int) -> None:
    """Open a real socket and immediately abort it with an RST."""
    sock = socket.create_connection((host, port), timeout=5.0)
    try:
        sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
        )
    finally:
        sock.close()


class ConsumerWorker(threading.Thread):
    def __init__(
        self,
        name: str,
        group_id: str,
        topic: str,
        assignments: List[int],
        host: str,
        port: int,
        poll_interval: float = 0.01,
    ):
        super().__init__(name=name, daemon=True)
        self.name = name
        self.group_id = group_id
        self.topic = topic
        self.assignments = list(assignments)
        self.client = BrokerClient(host, port, timeout=10.0)
        self.poll_interval = poll_interval
        self.offset = {partition: 0 for partition in self.assignments}
        self.records: List[dict] = []
        self.errors: List[str] = []
        self.stop_event = threading.Event()
        self.lock = threading.Lock()

    def run(self) -> None:
        try:
            self.client.connect()
            while not self.stop_event.is_set():
                for partition in self.assignments:
                    try:
                        result = self.client.poll(
                            self.group_id,
                            self.topic,
                            partition,
                            self.offset[partition],
                            max_records=300,
                        )
                        batch = result.get("records", [])
                        if batch:
                            with self.lock:
                                self.records.extend(batch)
                        next_offset = int(result.get("next_offset", self.offset[partition]))
                        if next_offset > self.offset[partition]:
                            self.offset[partition] = next_offset
                            self.client.commit_offsets(
                                self.group_id, self.topic, {partition: next_offset}
                            )
                    except Exception as exc:  # noqa: BLE001 - worker keeps trying
                        self.errors.append("%s: %s" % (type(exc).__name__, exc))
                self.stop_event.wait(self.poll_interval)
        finally:
            self.client.close()

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=3.0)

    def values_for(self, partitions: Optional[List[int]] = None) -> List[str]:
        allowed = None if partitions is None else set(partitions)
        with self.lock:
            return [
                record["value"]
                for record in self.records
                if allowed is None or record["partition"] in allowed
            ]

    def records_for(self, partitions: Optional[List[int]] = None) -> List[dict]:
        allowed = None if partitions is None else set(partitions)
        with self.lock:
            return [
                dict(record)
                for record in self.records
                if allowed is None or record["partition"] in allowed
            ]
