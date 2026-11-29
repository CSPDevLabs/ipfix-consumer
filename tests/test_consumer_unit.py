"""
Unit tests for consumer.py.

Run:  python -m pytest test_consumer.py -v      (or: python -m unittest -v)

"""
import asyncio
import json
import re
import sys
import types
import unittest
from collections import namedtuple
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

# ---------------------------------------------------------------------
# Import shims (only used when the real libraries are absent)
# ---------------------------------------------------------------------
try:
    import aiokafka  # noqa: F401
    import asyncpg  # noqa: F401
except ImportError:  # pragma: no cover
    def _mod(name, **attrs):
        m = types.ModuleType(name)
        m.__dict__.update(attrs)
        sys.modules[name] = m
        return m

    _mod("asyncpg", create_pool=None)
    _mod("aiokafka", AIOKafkaConsumer=object, AIOKafkaProducer=object)
    _mod("aiokafka.coordinator")
    _mod("aiokafka.coordinator.assignors")
    _mod("aiokafka.coordinator.assignors.roundrobin",
         RoundRobinPartitionAssignor=object)
    _mod("aiokafka.abc", ConsumerRebalanceListener=object)
    _mod("aiokafka.structs",
         TopicPartition=namedtuple("TopicPartition", "topic partition"))

import consumer  # noqa: E402
from aiokafka.structs import TopicPartition  # noqa: E402


# ---------------------------------------------------------------------
# Helpers / fakes
# ---------------------------------------------------------------------
def make_msg(offset=0, topic="ipfix-cluster1", partition=0, value=None,
             timestamp=1700000000000):
    if value is None:
        value = json.dumps({
            "type": "IPFIX",
            "sampler_address": "10.0.0.1",
            "time_received_ns": 123,
            "observation_domain_id": 7,
        }).encode()
    return SimpleNamespace(topic=topic, partition=partition, offset=offset,
                           value=value, timestamp=timestamp)


class FakeTxn:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeConn:
    def __init__(self, execute=None):
        self.execute = execute or AsyncMock(return_value="INSERT 0 1")
        self.transaction_used = 0

    def transaction(self):
        self.transaction_used += 1
        return FakeTxn()


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn
        self.acquire_count = 0

    def acquire(self):
        self.acquire_count += 1
        return FakeAcquire(self.conn)


class FakeReader:
    def __init__(self, line: bytes):
        self.line = line

    async def readline(self):
        return self.line


class FakeWriter:
    def __init__(self):
        self.data = b""
        self.closed = False

    def write(self, b):
        self.data += b

    async def drain(self):
        pass

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


class FakeConsumer:
    """Async-iterable stand-in for AIOKafkaConsumer."""
    def __init__(self, messages):
        self.messages = messages
        self.commit = AsyncMock()

    def __aiter__(self):
        async def gen():
            for m in self.messages:
                yield m
        return gen()


# ---------------------------------------------------------------------
# Topic pattern
# ---------------------------------------------------------------------
class TopicPatternTests(unittest.TestCase):
    def setUp(self):
        self.rx = re.compile(consumer.KAFKA_TOPIC_PATTERN)

    def test_matches_ipfix_topics(self):
        for t in ("ipfix-cluster1", "ipfix-a", "ipfix-dlq-archive"):
            self.assertIsNotNone(self.rx.match(t), t)

    def test_excludes_dlq_topic_exactly(self):
        self.assertIsNone(self.rx.match(consumer.KAFKA_DLQ_TOPIC))

    def test_excludes_non_ipfix_topics(self):
        for t in ("netflow-x", "ipfix", "ipfix-", "xipfix-a"):
            self.assertIsNone(self.rx.match(t), t)


# ---------------------------------------------------------------------
# decode_ipfix_message
# ---------------------------------------------------------------------
class DecodeTests(unittest.TestCase):
    def test_valid_message(self):
        data = consumer.decode_ipfix_message(make_msg())
        self.assertEqual(data["type"], "IPFIX")
        self.assertEqual(data["sampler_address"], "10.0.0.1")

    def test_null_value(self):
        with self.assertRaisesRegex(ValueError, "null value"):
            consumer.decode_ipfix_message(SimpleNamespace(value=None))

    def test_invalid_utf8(self):
        with self.assertRaises(UnicodeDecodeError):
            consumer.decode_ipfix_message(make_msg(value=b"\xff\xfe"))

    def test_invalid_json(self):
        with self.assertRaises(json.JSONDecodeError):
            consumer.decode_ipfix_message(make_msg(value=b"{not json"))

    def test_non_object_json(self):
        for payload in (b"[1,2]", b'"str"', b"42", b"null"):
            with self.assertRaisesRegex(ValueError, "JSON object"):
                consumer.decode_ipfix_message(make_msg(value=payload))

    def test_wrong_type(self):
        with self.assertRaisesRegex(ValueError, "Unexpected message type"):
            consumer.decode_ipfix_message(
                make_msg(value=b'{"type": "NETFLOW"}'))

    def test_missing_type(self):
        with self.assertRaisesRegex(ValueError, "Unexpected message type"):
            consumer.decode_ipfix_message(make_msg(value=b"{}"))


# ---------------------------------------------------------------------
# SQL layer
# ---------------------------------------------------------------------
class InsertFlowTests(unittest.IsolatedAsyncioTestCase):
    async def test_returns_true_when_row_inserted(self):
        conn = FakeConn(AsyncMock(return_value="INSERT 0 1"))
        self.assertTrue(await consumer.insert_flow(
            conn, "c1", make_msg(5), {"type": "IPFIX"}))

    async def test_returns_false_on_conflict_duplicate(self):
        conn = FakeConn(AsyncMock(return_value="INSERT 0 0"))
        self.assertFalse(await consumer.insert_flow(
            conn, "c1", make_msg(5), {"type": "IPFIX"}))

    async def test_passes_expected_values_and_conflict_clause(self):
        conn = FakeConn()
        msg = make_msg(offset=9, topic="ipfix-x", partition=3)
        data = {"sampler_address": "1.1.1.1", "time_received_ns": 55,
                "observation_domain_id": 4}
        await consumer.insert_flow(conn, "x", msg, data)
        sql, *values = conn.execute.call_args.args
        self.assertIn("ON CONFLICT", sql)
        self.assertEqual(values, ["x", "1.1.1.1", "ipfix-x", 3, 9, 55, 4,
                                  json.dumps(data)])

    async def test_device_fallback_order(self):
        cases = [
            ({"sampler_address": "a", "device": "b", "exporter_name": "c"}, "a"),
            ({"device": "b", "exporter_name": "c"}, "b"),
            ({"exporter_name": "c"}, "c"),
            ({}, None),
        ]
        for data, expected in cases:
            conn = FakeConn()
            await consumer.insert_flow(conn, "c", make_msg(), data)
            self.assertEqual(conn.execute.call_args.args[2], expected, data)


class InsertFlowBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_empty_batch_does_not_touch_pool(self):
        pool = FakePool(FakeConn())
        await consumer.insert_flow_batch(pool, [])
        self.assertEqual(pool.acquire_count, 0)

    async def test_multi_row_placeholders_and_values(self):
        conn = FakeConn()
        pool = FakePool(conn)
        d1 = {"sampler_address": "1.1.1.1", "time_received_ns": 1,
              "observation_domain_id": 10}
        d2 = {"device": "dev2", "time_received_ns": 2,
              "observation_domain_id": 20}
        records = [("c1", make_msg(100), d1), ("c1", make_msg(101), d2)]

        await consumer.insert_flow_batch(pool, records)

        sql, *values = conn.execute.call_args.args
        self.assertEqual(len(values), 16)
        self.assertIn("($1, $2, $3, $4, $5, $6, $7, $8::jsonb)", sql)
        self.assertIn("($9, $10, $11, $12, $13, $14, $15, $16::jsonb)", sql)
        self.assertIn("ON CONFLICT", sql)
        self.assertIn("DO NOTHING", sql)
        self.assertEqual(values[:8], ["c1", "1.1.1.1", "ipfix-cluster1", 0,
                                      100, 1, 10, json.dumps(d1)])
        self.assertEqual(values[8:], ["c1", "dev2", "ipfix-cluster1", 0,
                                      101, 2, 20, json.dumps(d2)])

    async def test_runs_inside_a_transaction(self):
        conn = FakeConn()
        await consumer.insert_flow_batch(
            FakePool(conn), [("c", make_msg(), {"type": "IPFIX"})])
        self.assertEqual(conn.transaction_used, 1)

    async def test_db_error_propagates(self):
        conn = FakeConn(AsyncMock(side_effect=RuntimeError("db down")))
        with self.assertRaisesRegex(RuntimeError, "db down"):
            await consumer.insert_flow_batch(
                FakePool(conn), [("c", make_msg(), {"type": "IPFIX"})])


# ---------------------------------------------------------------------
# insert_with_retry
# ---------------------------------------------------------------------
class InsertWithRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_success_first_attempt(self):
        conn = FakeConn()
        with patch.object(consumer.asyncio, "sleep", AsyncMock()) as sleep:
            result = await consumer.insert_with_retry(
                FakePool(conn), "c", make_msg(), {"type": "IPFIX"})
        self.assertIsNone(result)
        self.assertEqual(conn.execute.await_count, 1)
        sleep.assert_not_awaited()

    async def test_duplicate_is_success(self):
        conn = FakeConn(AsyncMock(return_value="INSERT 0 0"))
        result = await consumer.insert_with_retry(
            FakePool(conn), "c", make_msg(), {"type": "IPFIX"})
        self.assertIsNone(result)

    async def test_retries_then_succeeds_with_capped_jitter(self):
        conn = FakeConn(AsyncMock(side_effect=[
            ConnectionError("x"), ConnectionError("y"), "INSERT 0 1"]))
        with patch.object(consumer.asyncio, "sleep", AsyncMock()) as sleep, \
                patch.object(consumer.random, "uniform",
                             return_value=0.1) as uniform, \
                patch.object(consumer, "DB_RETRY_BASE_SECONDS", 1.0), \
                patch.object(consumer, "DB_RETRY_MAX_SECONDS", 30.0):
            result = await consumer.insert_with_retry(
                FakePool(conn), "c", make_msg(), {"type": "IPFIX"})
        self.assertIsNone(result)
        self.assertEqual(conn.execute.await_count, 3)
        # exponential upper bounds: 1, 2
        self.assertEqual([c.args for c in uniform.call_args_list],
                         [(0, 1.0), (0, 2.0)])
        self.assertEqual(sleep.await_count, 2)

    async def test_backoff_upper_bound_is_capped(self):
        conn = FakeConn(AsyncMock(side_effect=ConnectionError("x")))
        with patch.object(consumer.asyncio, "sleep", AsyncMock()), \
                patch.object(consumer.random, "uniform",
                             return_value=0) as uniform, \
                patch.object(consumer, "DB_MAX_RETRIES", 6), \
                patch.object(consumer, "DB_RETRY_BASE_SECONDS", 10.0), \
                patch.object(consumer, "DB_RETRY_MAX_SECONDS", 15.0):
            await consumer.insert_with_retry(
                FakePool(conn), "c", make_msg(), {"type": "IPFIX"})
        bounds = [c.args[1] for c in uniform.call_args_list]
        self.assertEqual(bounds, [10.0, 15.0, 15.0, 15.0, 15.0])

    async def test_returns_last_exception_after_exhausting_retries(self):
        err = ConnectionError("always")
        conn = FakeConn(AsyncMock(side_effect=err))
        with patch.object(consumer.asyncio, "sleep", AsyncMock()), \
                patch.object(consumer, "DB_MAX_RETRIES", 3):
            result = await consumer.insert_with_retry(
                FakePool(conn), "c", make_msg(), {"type": "IPFIX"})
        self.assertIs(result, err)
        self.assertEqual(conn.execute.await_count, 3)


# ---------------------------------------------------------------------
# DLQ + commit
# ---------------------------------------------------------------------
class DlqTests(unittest.IsolatedAsyncioTestCase):
    async def test_dlq_record_structure(self):
        producer = MagicMock()
        producer.send_and_wait = AsyncMock()
        msg = make_msg(offset=42, topic="ipfix-c9", partition=2)

        await consumer.publish_to_dlq(
            producer, msg, "c9", "message_validation",
            ValueError("bad"), 0, "raw-text")

        producer.send_and_wait.assert_awaited_once()
        args, kwargs = producer.send_and_wait.call_args
        self.assertEqual(args[0], consumer.KAFKA_DLQ_TOPIC)
        rec = kwargs["value"]
        self.assertEqual(rec["cluster_id"], "c9")
        self.assertEqual(rec["source"], {
            "topic": "ipfix-c9", "partition": 2, "offset": 42,
            "timestamp": msg.timestamp})
        self.assertEqual(rec["failure"]["stage"], "message_validation")
        self.assertEqual(rec["failure"]["error_type"], "ValueError")
        self.assertEqual(rec["failure"]["error_message"], "bad")
        self.assertEqual(rec["failure"]["retry_count"], 0)
        self.assertIn("failed_at", rec["failure"])
        self.assertEqual(rec["original_message"], "raw-text")

    async def test_dlq_record_is_json_serialisable(self):
        producer = MagicMock()
        producer.send_and_wait = AsyncMock()
        await consumer.publish_to_dlq(
            producer, make_msg(), "c", "postgres_insert",
            RuntimeError("x"), 5, {"type": "IPFIX"})
        json.dumps(producer.send_and_wait.call_args.kwargs["value"])

    async def test_best_effort_swallows_errors(self):
        producer = MagicMock()
        producer.send_and_wait = AsyncMock(side_effect=RuntimeError("kafka"))
        # must not raise
        await consumer.publish_to_dlq_best_effort(
            producer, make_msg(), "c", "stage", ValueError("e"), 0, None)

    async def test_publish_to_dlq_propagates_errors(self):
        producer = MagicMock()
        producer.send_and_wait = AsyncMock(side_effect=RuntimeError("kafka"))
        with self.assertRaises(RuntimeError):
            await consumer.publish_to_dlq(
                producer, make_msg(), "c", "stage", ValueError("e"), 0, None)


class CommitTests(unittest.IsolatedAsyncioTestCase):
    async def test_commits_next_offset_for_that_partition_only(self):
        cons = MagicMock()
        cons.commit = AsyncMock()
        await consumer.commit_message(
            cons, make_msg(offset=41, topic="ipfix-a", partition=3))
        cons.commit.assert_awaited_once_with(
            {TopicPartition("ipfix-a", 3): 42})


# ---------------------------------------------------------------------
# process_batch
# ---------------------------------------------------------------------
class ProcessBatchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cons = MagicMock()
        self.producer = MagicMock()
        self.pool = MagicMock()
        p = [
            patch.object(consumer, "insert_flow_batch", AsyncMock()),
            patch.object(consumer, "insert_with_retry",
                         AsyncMock(return_value=None)),
            patch.object(consumer, "publish_to_dlq_best_effort", AsyncMock()),
            patch.object(consumer, "commit_message", AsyncMock()),
        ]
        (self.insert_batch, self.insert_one,
         self.dlq, self.commit) = [x.start() for x in p]
        for x in p:
            self.addCleanup(x.stop)

    async def run_batch(self, messages):
        await consumer.process_batch(
            self.cons, self.producer, self.pool, messages)

    async def test_all_valid_inserted_and_last_offset_committed(self):
        msgs = [make_msg(i) for i in range(3)]
        await self.run_batch(msgs)

        records = self.insert_batch.await_args.args[1]
        self.assertEqual([r[1].offset for r in records], [0, 1, 2])
        self.assertEqual({r[0] for r in records}, {"cluster1"})  # prefix removed
        self.dlq.assert_not_awaited()
        self.commit.assert_awaited_once_with(self.cons, msgs[-1])

    async def test_invalid_messages_go_to_dlq_and_valid_still_inserted(self):
        good = make_msg(0)
        bad = make_msg(1, value=b"{broken")
        await self.run_batch([good, bad])

        self.assertEqual(len(self.insert_batch.await_args.args[1]), 1)
        kw = self.dlq.await_args.kwargs
        self.assertEqual(kw["error_stage"], "message_validation")
        self.assertEqual(kw["retry_count"], 0)
        self.assertEqual(kw["original_message"], "{broken")
        self.assertEqual(kw["message"].offset, 1)
        # commit covers the invalid trailing message too
        self.commit.assert_awaited_once_with(self.cons, bad)

    async def test_null_value_dlq_original_message_is_none(self):
        bad = make_msg(0)
        bad.value = None
        await self.run_batch([bad])
        self.assertIsNone(self.dlq.await_args.kwargs["original_message"])

    async def test_undecodable_bytes_use_replacement_chars_in_dlq(self):
        bad = make_msg(0, value=b"\xff\xfe")
        await self.run_batch([bad])
        self.assertIn("\ufffd", self.dlq.await_args.kwargs["original_message"])

    async def test_all_invalid_skips_insert_but_commits(self):
        msgs = [make_msg(0, value=b"x"), make_msg(1, value=b"y")]
        await self.run_batch(msgs)
        self.insert_batch.assert_not_awaited()
        self.assertEqual(self.dlq.await_count, 2)
        self.commit.assert_awaited_once_with(self.cons, msgs[-1])

    async def test_batch_failure_falls_back_to_individual_inserts(self):
        self.insert_batch.side_effect = RuntimeError("batch failed")
        msgs = [make_msg(i) for i in range(3)]
        await self.run_batch(msgs)

        self.assertEqual(self.insert_one.await_count, 3)
        self.dlq.assert_not_awaited()
        self.commit.assert_awaited_once_with(self.cons, msgs[-1])

    async def test_individual_failure_is_sent_to_dlq(self):
        self.insert_batch.side_effect = RuntimeError("batch failed")
        boom = ConnectionError("still down")
        results = iter([None, boom, None])

        async def fake_insert_with_retry(*args, **kwargs):
            return next(results)

        self.insert_one.side_effect = fake_insert_with_retry
        msgs = [make_msg(i) for i in range(3)]
        await self.run_batch(msgs)

        self.dlq.assert_awaited_once()
        kw = self.dlq.await_args.kwargs
        self.assertEqual(kw["error_stage"], "postgres_insert")
        self.assertIs(kw["error"], boom)
        self.assertEqual(kw["retry_count"], consumer.DB_MAX_RETRIES)
        self.assertEqual(kw["message"].offset, 1)
        self.commit.assert_awaited_once_with(self.cons, msgs[-1])

    async def test_commit_failure_propagates(self):
        self.commit.side_effect = RuntimeError("commit failed")
        with self.assertRaisesRegex(RuntimeError, "commit failed"):
            await self.run_batch([make_msg(0)])

    async def test_commit_happens_after_inserts_and_dlq(self):
        order = []
        self.insert_batch.side_effect = lambda *a, **k: order.append("insert")
        self.dlq.side_effect = lambda *a, **k: order.append("dlq")
        self.commit.side_effect = lambda *a, **k: order.append("commit")
        await self.run_batch([make_msg(0), make_msg(1, value=b"bad")])
        self.assertEqual(order, ["dlq", "insert", "commit"])


# ---------------------------------------------------------------------
# Health endpoint
# ---------------------------------------------------------------------
class HealthTests(unittest.IsolatedAsyncioTestCase):
    async def call(self, request_line, ready, shutting_down=False):
        writer = FakeWriter()
        with patch.object(consumer, "HEALTH_READY", ready), \
                patch.object(consumer, "HEALTH_SHUTTING_DOWN", shutting_down):
            await consumer.health_check_handler(
                FakeReader(request_line), writer)
        self.assertTrue(writer.closed)
        return writer.data.decode()

    async def test_live_always_ok(self):
        out = await self.call(b"GET /health/live HTTP/1.1\r\n", ready=False)
        self.assertTrue(out.startswith("HTTP/1.1 200 OK"))

    async def test_ready_when_ready(self):
        out = await self.call(b"GET /health/ready HTTP/1.1\r\n", ready=True)
        self.assertTrue(out.startswith("HTTP/1.1 200 OK"))
        self.assertTrue(out.endswith("OK\n"))

    async def test_not_ready_before_startup(self):
        out = await self.call(b"GET /health/ready HTTP/1.1\r\n", ready=False)
        self.assertTrue(out.startswith("HTTP/1.1 503"))
        self.assertTrue(out.endswith("NOT READY\n"))

    async def test_not_ready_while_shutting_down(self):
        out = await self.call(b"GET /health/ready HTTP/1.1\r\n",
                              ready=True, shutting_down=True)
        self.assertTrue(out.startswith("HTTP/1.1 503"))

    async def test_unknown_path_404(self):
        out = await self.call(b"GET /nope HTTP/1.1\r\n", ready=True)
        self.assertTrue(out.startswith("HTTP/1.1 404"))

    async def test_malformed_request_400(self):
        out = await self.call(b"\r\n", ready=True)
        self.assertTrue(out.startswith("HTTP/1.1 400"))

    async def test_content_length_matches_body(self):
        out = await self.call(b"GET /health/live HTTP/1.1\r\n", ready=True)
        headers, body = out.split("\r\n\r\n", 1)
        self.assertIn(f"Content-Length: {len(body.encode())}", headers)


# ---------------------------------------------------------------------
# PartitionWorkerManager
# ---------------------------------------------------------------------
class WorkerManagerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        for target, value in (("BATCH_SIZE", 3),
                              ("BATCH_COLLECTION_TIMEOUT_SECONDS", 0.05)):
            p = patch.object(consumer, target, value)
            p.start()
            self.addCleanup(p.stop)

    async def asyncSetUp(self):
        self.fatal = asyncio.get_running_loop().create_future()
        self.mgr = consumer.PartitionWorkerManager(
            MagicMock(), MagicMock(), MagicMock(), self.fatal)
        self.addAsyncCleanup(self._cleanup)

    async def _cleanup(self):
        await self.mgr.stop_all(drain=False)
        if self.fatal.done() and not self.fatal.cancelled():
            self.fatal.exception()  # mark retrieved

    async def test_assignment_creates_one_worker_per_topic_partition(self):
        tps = [TopicPartition("ipfix-a", 0), TopicPartition("ipfix-b", 0),
               TopicPartition("ipfix-a", 1)]
        await self.mgr.on_partitions_assigned(tps)
        self.assertEqual(set(self.mgr.tasks), set(tps))
        self.assertEqual(set(self.mgr.queues), set(tps))

    async def test_reassignment_does_not_duplicate_worker(self):
        tp = TopicPartition("ipfix-a", 0)
        await self.mgr.on_partitions_assigned([tp])
        first = self.mgr.tasks[tp]
        await self.mgr.on_partitions_assigned([tp])
        self.assertIs(self.mgr.tasks[tp], first)

    async def test_worker_batches_by_size_then_flushes_on_timeout(self):
        tp = TopicPartition("ipfix-a", 0)
        batches = []

        async def fake_process(cons, prod, pool, messages):
            batches.append([m.offset for m in messages])

        with patch.object(consumer, "process_batch", fake_process):
            await self.mgr.on_partitions_assigned([tp])
            for i in range(5):
                await self.mgr.queues[tp].put(make_msg(i))
            await self.mgr.on_partitions_revoked([tp])  # drains

        self.assertEqual(batches, [[0, 1, 2], [3, 4]])
        self.assertNotIn(tp, self.mgr.tasks)
        self.assertNotIn(tp, self.mgr.queues)

    async def test_revoke_drains_everything_before_stopping(self):
        tp = TopicPartition("ipfix-a", 0)
        processed = []

        async def slow_process(cons, prod, pool, messages):
            await asyncio.sleep(0.02)
            processed.extend(m.offset for m in messages)

        with patch.object(consumer, "process_batch", slow_process):
            await self.mgr.on_partitions_assigned([tp])
            for i in range(7):
                await self.mgr.queues[tp].put(make_msg(i))
            await self.mgr.on_partitions_revoked([tp])

        self.assertEqual(processed, list(range(7)))

    async def test_lost_partitions_cancel_without_processing_backlog(self):
        tp = TopicPartition("ipfix-a", 0)
        started = asyncio.Event()
        never = asyncio.Event()
        processed = []

        async def blocking_process(cons, prod, pool, messages):
            started.set()
            await never.wait()
            processed.extend(messages)

        with patch.object(consumer, "process_batch", blocking_process):
            await self.mgr.on_partitions_assigned([tp])
            for i in range(6):
                await self.mgr.queues[tp].put(make_msg(i))
            await asyncio.wait_for(started.wait(), 1)
            await self.mgr.on_partitions_lost([tp])

        self.assertEqual(processed, [])
        self.assertNotIn(tp, self.mgr.tasks)
        self.assertNotIn(tp, self.mgr.queues)

    async def test_worker_failure_sets_fatal_error_and_stops_worker(self):
        tp = TopicPartition("ipfix-a", 0)
        calls = []

        async def failing(cons, prod, pool, messages):
            calls.append(messages)
            raise RuntimeError("commit failed")

        with patch.object(consumer, "process_batch", failing):
            await self.mgr.on_partitions_assigned([tp])
            await self.mgr.queues[tp].put(make_msg(0))
            await asyncio.wait_for(asyncio.wait({self.fatal}), 1)
            await asyncio.wait_for(self.mgr.tasks[tp], 1)
            # later messages must NOT be processed by the dead worker
            await self.mgr.queues[tp].put(make_msg(1))
            await asyncio.sleep(0.1)

        self.assertTrue(self.fatal.done())
        self.assertIsInstance(self.fatal.exception(), RuntimeError)
        self.assertEqual(len(calls), 1)

    async def test_stop_unknown_partition_is_noop(self):
        await self.mgr.stop_partition_worker(
            TopicPartition("ipfix-zzz", 9), drain=True)

    async def test_drain_skipped_when_fatal_error_already_set(self):
        tp = TopicPartition("ipfix-a", 0)
        never = asyncio.Event()

        async def blocking(cons, prod, pool, messages):
            await never.wait()

        with patch.object(consumer, "process_batch", blocking):
            await self.mgr.on_partitions_assigned([tp])
            await self.mgr.queues[tp].put(make_msg(0))
            await asyncio.sleep(0.02)
            self.fatal.set_exception(RuntimeError("fatal"))
            # must return promptly instead of waiting for queue.join()
            await asyncio.wait_for(
                self.mgr.stop_partition_worker(tp, drain=True), 1)
        self.assertNotIn(tp, self.mgr.tasks)


# ---------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------
class DispatcherTests(unittest.IsolatedAsyncioTestCase):
    async def test_routes_by_topic_and_partition(self):
        mgr = SimpleNamespace(queues={
            TopicPartition("ipfix-a", 0): asyncio.Queue(),
            TopicPartition("ipfix-b", 0): asyncio.Queue(),
            TopicPartition("ipfix-a", 1): asyncio.Queue(),
        })
        msgs = [make_msg(0, "ipfix-a", 0), make_msg(1, "ipfix-b", 0),
                make_msg(2, "ipfix-a", 1), make_msg(3, "ipfix-a", 0)]

        await consumer.dispatch_messages(FakeConsumer(msgs), mgr)

        def drain(q):
            out = []
            while not q.empty():
                out.append(q.get_nowait().offset)
            return out

        self.assertEqual(drain(mgr.queues[TopicPartition("ipfix-a", 0)]), [0, 3])
        self.assertEqual(drain(mgr.queues[TopicPartition("ipfix-b", 0)]), [1])
        self.assertEqual(drain(mgr.queues[TopicPartition("ipfix-a", 1)]), [2])

    async def test_missing_worker_raises_instead_of_dropping_message(self):
        mgr = SimpleNamespace(queues={})
        with self.assertRaisesRegex(RuntimeError, "No worker exists"):
            await consumer.dispatch_messages(
                FakeConsumer([make_msg(0)]), mgr)

    async def test_backpressure_when_queue_full(self):
        q = asyncio.Queue(maxsize=1)
        mgr = SimpleNamespace(queues={TopicPartition("ipfix-a", 0): q})
        task = asyncio.create_task(consumer.dispatch_messages(
            FakeConsumer([make_msg(0, "ipfix-a", 0), make_msg(1, "ipfix-a", 0)]), mgr))
        await asyncio.sleep(0.05)
        self.assertFalse(task.done())  # blocked on full queue
        q.get_nowait()
        await asyncio.wait_for(task, 1)
        self.assertEqual(q.get_nowait().offset, 1)


# ---------------------------------------------------------------------
# Startup retry helper
# ---------------------------------------------------------------------
class StartWithRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_returns_result_on_first_success(self):
        op = AsyncMock(return_value="pool")
        self.assertEqual(await consumer.start_with_retry("db", op), "pool")
        op.assert_awaited_once()

    async def test_retries_then_succeeds(self):
        op = AsyncMock(side_effect=[OSError("x"), "pool"])
        with patch.object(consumer.asyncio, "sleep", AsyncMock()) as sleep:
            self.assertEqual(await consumer.start_with_retry("db", op), "pool")
        self.assertEqual(op.await_count, 2)
        sleep.assert_awaited_once_with(consumer.STARTUP_RETRY_DELAY_SECONDS)

    async def test_raises_after_max_attempts(self):
        op = AsyncMock(side_effect=OSError("down"))
        with patch.object(consumer.asyncio, "sleep", AsyncMock()):
            with self.assertRaises(OSError):
                await consumer.start_with_retry("db", op)
        self.assertEqual(op.await_count, consumer.STARTUP_MAX_ATTEMPTS)


if __name__ == "__main__":
    unittest.main()
