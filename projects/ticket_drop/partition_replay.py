"""Native two-partition Kafka -> SQLite -> full-refresh dbt acceptance drill."""
from contextlib import closing
from dataclasses import asdict
from datetime import date, datetime
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from incremental_projection import advance, init_projection, stored_cut
from integrated_replay import mart
from kafka_restart import CRASH, TOPIC, consumer, local_broker
from ledger import Event, init, snapshot
from publication import build, dense_receipts, init_publication, publish, read
from receipts import acknowledged_offsets, init_receipts, record

PARTITIONS = (0, 1)
WAREHOUSE_EXIT = 94


def cut(endpoint, partitions=PARTITIONS):
    with closing(consumer(endpoint)) as observer:
        response = observer.committed([TopicPartition(TOPIC, p) for p in partitions], timeout=10)
        return acknowledged_offsets(TOPIC, partitions, response)


def worker(endpoint, db_path, partition, offset, crash):
    with closing(consumer(endpoint)) as client, closing(sqlite3.connect(db_path)) as db:
        # Explicit assignment makes the exact crash/replay sequence deterministic.
        # This is not a coordinator-driven ownership test.
        client.assign([TopicPartition(TOPIC, partition, offset)])
        msg = client.poll(15)
        assert msg is not None and not msg.error(), msg
        assert (msg.topic(), msg.partition(), msg.offset()) == (TOPIC, partition, offset)
        accepted = record(db, msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value())
        print(json.dumps([accepted, snapshot(db)["net_cents"]]), flush=True)
        if crash:
            os._exit(CRASH)
        commit = client.commit(message=msg, asynchronous=False)
        assert acknowledged_offsets(TOPIC, (partition,), commit) == {partition: offset + 1}


def run(kafka):
    with local_broker(kafka) as (endpoint, work, generation):
        admin = AdminClient({"bootstrap.servers": endpoint})
        admin.create_topics([NewTopic(TOPIC, num_partitions=2, replication_factor=1)])[TOPIC].result(20)
        parts = admin.list_topics(topic=TOPIC, timeout=12).topics[TOPIC].partitions
        assert set(parts) == set(PARTITIONS)
        producer = Producer({"bootstrap.servers": endpoint, "enable.idempotence": True})
        path = work / "ledger.sqlite3"
        projection = work / "projection.sqlite3"
        with closing(sqlite3.connect(projection)) as db:
            init_projection(db)
        order = {}
        with closing(sqlite3.connect(path)) as db:
            init(db)
            init_receipts(db)
            init_publication(db)

        def step(partition, offset, accepted, net, *, event=None, crash=False):
            if event:
                delivery = []
                producer.produce(TOPIC, partition=partition, key=event.order_id,
                                 value=json.dumps(asdict(event)),
                                 on_delivery=lambda err, msg: delivery.append((err, msg.partition(), msg.offset())))
                assert producer.flush(15) == 0 and delivery == [(None, partition, offset)]
                order[partition, offset] = len(order) + 1
            else:
                assert cut(endpoint, (partition,))[partition] == offset
            child = subprocess.run([sys.executable, __file__, "worker", endpoint, str(path),
                                    str(partition), str(offset), str(int(crash))],
                                   text=True, capture_output=True, timeout=30)
            assert child.returncode == (CRASH if crash else 0), child
            got_accept, got_net = json.loads(child.stdout)
            assert (got_accept, got_net) == (accepted, net), child.stdout

        sale_a = Event("sale-1", "ord-1", "sale", 6500, "2026-11-23T06:00:01Z")
        sale_b = Event("sale-2", "ord-2", "sale", 4500, "2026-11-23T06:00:05Z")
        refund = Event("refund-1", "ord-1", "refund", 1500, "2026-11-23T06:00:03Z")
        late = Event("refund-late", "ord-1", "refund", 3000, "2026-11-23T05:59:59Z")
        step(0, 0, True, 6500, event=sale_a)
        step(1, 0, True, 11000, event=sale_b)
        step(0, 1, True, 9500, event=refund)
        assert cut(endpoint) == {0: 2, 1: 1}

        def build_at(ordinal, frontier, eligible, expected_net, expected_revision, *, crash_before_publish=False):
            # Writers are idle at these cut points; this is not an atomic snapshot across stores.
            assert cut(endpoint) == frontier
            with closing(sqlite3.connect(path)) as db:
                receipts = dense_receipts(db, TOPIC, frontier)
                candidate = build(db, TOPIC, generation, frontier)
                sink_net = snapshot(db)["net_cents"]
            assert sink_net == 6500
            expected_delta = (4, 3) if ordinal == "before" else (1, 1)
            with closing(sqlite3.connect(projection)) as db:
                assert advance(db, TOPIC, generation, frontier, receipts) == expected_delta
            # Reopen the target to exercise durable progress and an idempotent retry.
            with closing(sqlite3.connect(projection)) as db:
                assert stored_cut(db) == (TOPIC, generation, frontier)
                assert advance(db, TOPIC, generation, frontier, receipts) == (0, 0)
                output = json.loads(candidate)["output"]
                projected_events = [json.loads(row[0]) for row in
                                    db.execute("SELECT payload FROM event ORDER BY id")]
                assert projected_events == output["events"]
                assert snapshot(db)["net_cents"] == expected_net
            print(f"Incremental projection: receipts={expected_delta[0]}; "
                  f"new events={expected_delta[1]}; retry=0", flush=True)
            by_arrival = sorted(receipts, key=lambda row: order[row.partition, row.offset])
            ids = [order[row.partition, row.offset] for row in by_arrival]
            assert ids == eligible
            rows = []
            canonical = {}
            for seq, row in enumerate(by_arrival, 1):
                e = row.event()
                effective = datetime.strptime(e.event_time, "%Y-%m-%dT%H:%M:%SZ")
                rows.append((seq, e.event_id, e.order_id, e.kind, e.cents, effective))
                canonical.setdefault(e.event_id, (*rows[-1][1:], seq))
            # Rebuild this cut in a fresh dbt/DuckDB database. Dense seq is private
            # to the cut and is not reused as an incremental broker checkpoint.
            destination = work / f"{ordinal}.duckdb"
            mart.setup(destination, rows)
            if crash_before_publish:
                with closing(sqlite3.connect(path)) as reader:
                    prior = read(reader)
                assert prior is not None and prior[0] == expected_revision
                child = subprocess.run(
                    [sys.executable, __file__, "warehouse-crash", str(destination), str(len(rows))],
                    text=True, capture_output=True, timeout=100,
                )
                assert child.returncode == WAREHOUSE_EXIT, child
                print(child.stdout, end="", flush=True)
                # Fresh connections independently prove that the output survived
                # and that readers are still pinned to their previous revision.
                assert mart.cursor(destination) == len(rows)
                with closing(sqlite3.connect(path)) as reader:
                    assert read(reader) == prior
                events, daily = mart.state(destination)
            else:
                events, daily = mart.entry(destination, len(rows), full=True)
            expected_daily = [(date(2026, 11, 23), 11000, 11000 - expected_net,
                               expected_net, len(canonical))]
            assert events == sorted(canonical.values()) and daily == expected_daily
            assert json.loads(candidate)["output"]["daily_net_and_count"] == [
                ["2026-11-23", expected_net, len(canonical)]]
            if crash_before_publish:
                print("Warehouse survived process exit; readers remain at revision "
                      f"{prior[0]} until publication.", flush=True)
                with closing(sqlite3.connect(path)) as db:
                    assert cut(endpoint) == frontier and build(db, TOPIC, generation, frontier) == candidate
            with closing(sqlite3.connect(path)) as publisher:
                assert publish(publisher, candidate, expected_revision) == "published"
                revision, visible = read(publisher)
                assert (revision, visible) == (expected_revision + 1, candidate)
                assert publish(publisher, candidate, revision) == "unchanged"
            print(f"next_offsets={frontier}; arrivals={ids}; SQLite={sink_net}; "
                  f"dbt and publication={expected_net}", flush=True)
            return ids

        step(0, 2, True, 6500, event=late, crash=True)
        step(1, 1, False, 6500, event=sale_b)
        before = build_at("before", {0: 2, 1: 2}, [1, 2, 3, 5], 9500, 0)
        step(0, 2, False, 6500)
        after = build_at("after", {0: 3, 1: 2}, [1, 2, 3, 4, 5], 6500, 1,
                         crash_before_publish=True)
        assert set(after) - set(before) == {4}
        assert not [seq for seq in after if seq > max(before)]
        print("Scalar max-arrival watermark would miss the newly eligible refund.", flush=True)
        del producer, admin


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run with assertions enabled (do not use Python -O).")
    if len(sys.argv) == 2:
        run(Path(sys.argv[1]).resolve())
    elif len(sys.argv) == 4 and sys.argv[1] == "warehouse-crash":
        _, _, database, through = sys.argv
        mart.entry(Path(database), int(through), full=True)
        os._exit(WAREHOUSE_EXIT)
    elif len(sys.argv) == 7 and sys.argv[1] == "worker":
        _, _, endpoint, db_path, p_id, offset, crash = sys.argv
        worker(endpoint, db_path, int(p_id), int(offset), bool(int(crash)))
    else:
        raise SystemExit("usage: partition_replay.py KAFKA_HOME")
