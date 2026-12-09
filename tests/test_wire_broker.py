import os
import socket
import tempfile
import time
import unittest

from txn_broker.client import BrokerClient, ConsumerWorker
from txn_broker.engine import BrokerConfig
from txn_broker.errors import BrokerClientError
from txn_broker.protocol import read_message, send_message
from txn_broker.server import BrokerServer

TOPIC = "orders"


def wait_for(predicate, timeout=5.0, interval=0.01):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class ProtocolFrameTest(unittest.TestCase):
    def test_length_prefixed_json_frame_round_trip(self):
        first, second = socket.socketpair()
        try:
            message = {"op": "ping", "params": {"value": "中文"}}
            send_message(first, message)
            self.assertEqual(read_message(second), message)
        finally:
            first.close()
            second.close()


class WireBrokerTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.data_dir = self.temp_dir.name
        self.config = BrokerConfig(
            data_dir=self.data_dir,
            recovery_timeout_seconds=0.12,
            scan_interval_seconds=0.01,
        )
        self.server = BrokerServer(self.config).start()
        self.host = self.server.host
        self.port = self.server.port
        self.admin = BrokerClient(self.host, self.port).connect()
        self.admin.create_topic(TOPIC, 3)

    def tearDown(self):
        self.admin.close()
        self.server.stop()
        self.temp_dir.cleanup()

    def test_commit_visibility_and_duplicate_marker(self):
        begun = self.admin.begin("txn-commit", "producer-commit", 1)
        generation = begun["generation"]
        self.admin.write(generation, TOPIC, 0, 0, "COMMITTED-0", epoch=1)
        first = self.admin.commit(generation, "txn-commit", "producer-commit", 1)
        second = self.admin.commit(generation, "txn-commit", "producer-commit", 1)

        self.assertEqual(len(first["markers"]), 1)
        self.assertTrue(second["idempotent"])
        self.assertEqual(first["markers"], second["markers"])

        polled = self.admin.poll("g-commit-test", TOPIC, 0, 0)
        self.assertEqual([record["value"] for record in polled["records"]], ["COMMITTED-0"])
        self.assertEqual(polled["next_offset"], 2)

        row = self.server.storage.conn.execute(
            "SELECT COUNT(*) AS count FROM records WHERE generation=? AND kind='COMMIT_MARKER'",
            (generation,),
        ).fetchone()
        self.assertEqual(int(row["count"]), 1)

    def test_real_reset_recovers_abort_and_rejects_late_commit(self):
        fault = BrokerClient(self.host, self.port).connect()
        begun = fault.begin("txn-reset", "producer-reset", 1)
        generation = begun["generation"]
        fault.write(generation, TOPIC, 0, 0, "FAULT-0", epoch=1)
        fault.write(generation, TOPIC, 1, 0, "FAULT-1", epoch=1)
        fault.reset()

        def recovered():
            with self.server.engine.lock:
                events = self.server.engine.storage.list_finalization_events()
            return any(
                event["generation"] == generation
                and event["outcome"] == "ABORTED"
                and event["trigger"] == "timeout"
                for event in events
            )

        self.assertTrue(wait_for(recovered, timeout=5.0))
        self.assertTrue(
            wait_for(
                lambda: self.server.engine.connection_stats()["counters"]["connections_reset"] >= 1,
                timeout=3.0,
            )
        )

        late = BrokerClient(self.host, self.port).connect()
        with self.assertRaises(BrokerClientError) as context:
            late.commit(generation, "txn-reset", "producer-reset", 1)
        self.assertEqual(context.exception.code, "transaction_finalized")
        replay = late.abort(generation, "txn-reset", "producer-reset", 1)
        self.assertTrue(replay["idempotent"])
        late.close()

        consumer = BrokerClient(self.host, self.port).connect()
        polled_p0 = consumer.poll("g-after-abort", TOPIC, 0, 0)
        polled_p1 = consumer.poll("g-after-abort", TOPIC, 1, 0)
        self.assertEqual(polled_p0["records"], [])
        self.assertEqual(polled_p1["records"], [])
        self.assertEqual(polled_p0["log_end"], 2)
        self.assertEqual(polled_p1["log_end"], 2)
        consumer.close()

    def test_competing_consumer_group_partition_assignment(self):
        workers = [
            ConsumerWorker("compete-p%d" % partition, "g-compete-test", TOPIC, [partition], self.host, self.port, 0.01)
            for partition in range(3)
        ]
        for worker in workers:
            worker.start()
        try:
            producer = BrokerClient(self.host, self.port).connect()
            begun = producer.begin("txn-group", "producer-group", 1)
            for partition in range(3):
                producer.write(
                    begun["generation"], TOPIC, partition, 0,
                    "GROUP-%d" % partition, epoch=1,
                )
            producer.commit(begun["generation"], "txn-group", "producer-group", 1)
            producer.close()

            for partition, worker in enumerate(workers):
                self.assertTrue(
                    wait_for(
                        lambda worker=worker, partition=partition: worker.values_for([partition]) == [
                            "GROUP-%d" % partition
                        ],
                        timeout=5.0,
                    ),
                    "partition %d consumer did not receive its record" % partition,
                )
        finally:
            for worker in workers:
                worker.stop()

    def test_state_survives_broker_restart(self):
        begun = self.admin.begin("txn-restarted-commit", "producer-restart", 1)
        self.admin.write(begun["generation"], TOPIC, 0, 0, "DURABLE", epoch=1)
        self.admin.commit(begun["generation"], "txn-restarted-commit", "producer-restart", 1)

        ongoing = self.admin.begin("txn-restarted-open", "producer-open", 1)
        self.admin.write(ongoing["generation"], TOPIC, 0, 1, "OPEN", epoch=1)
        self.server.engine.stop_reaper()
        self.admin.close()
        self.server.stop()

        restarted = BrokerServer(
            BrokerConfig(data_dir=self.data_dir, recovery_timeout_seconds=10.0)
        ).start()
        try:
            client = BrokerClient(restarted.host, restarted.port).connect()
            stats = client.stats()
            self.assertEqual(stats["counts"]["data_records"], 2)
            self.assertEqual(stats["counts"]["ongoing"], 1)
            recovered = client.recover()
            self.assertEqual(len(recovered["aborted"]), 1)
            polled = client.poll("g-restart", TOPIC, 0, 0)
            self.assertEqual([record["value"] for record in polled["records"]], ["DURABLE"])
            client.close()
        finally:
            restarted.stop()


if __name__ == "__main__":
    unittest.main()
