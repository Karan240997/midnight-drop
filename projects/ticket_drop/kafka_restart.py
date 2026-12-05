"""One-partition, single-broker restart drill. Synthetic data only."""
from contextlib import closing
from dataclasses import asdict
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from ledger import Event, incident, init, snapshot
from receipts import acknowledged_offsets, init_receipts, record

CRASH = 77
TOPIC = "midnight-drop"
GROUP = "midnight-drop-restart"

def consumer(endpoint):
    return Consumer({"bootstrap.servers": endpoint, "group.id": GROUP,
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "auto.offset.reset": "earliest", "session.timeout.ms": 6000})

def consume(endpoint, path, count, crash_offset):
    client = consumer(endpoint)
    try:
        client.subscribe([TOPIC])
        deadline = time.monotonic() + 30
        with closing(sqlite3.connect(path)) as db:
            init(db)
            init_receipts(db)
            for _ in range(count):
                msg = None
                while msg is None and time.monotonic() < deadline:
                    msg = client.poll(0.5)
                if msg is None:
                    raise TimeoutError("Kafka poll deadline reached")
                if msg.error():
                    raise RuntimeError(msg.error())
                event = Event(**json.loads(msg.value()))
                if msg.partition() != 0 or msg.key().decode() != event.order_id:
                    raise ValueError("unexpected partition or order key")
                accepted = record(db, msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value())
                print(json.dumps({"topic": msg.topic(), "partition": msg.partition(),
                                  "offset": msg.offset(), "event_id": event.event_id,
                                  "accepted": accepted, **snapshot(db)}), flush=True)
                if msg.offset() == crash_offset:
                    os._exit(CRASH)
                committed = client.commit(message=msg, asynchronous=False)
                if len(committed) != 1 or committed[0].error or committed[0].offset != msg.offset() + 1:
                    raise RuntimeError(f"unexpected commit response: {committed}")
    finally:
        client.close()

def ports():
    with socket.socket() as first, socket.socket() as second:
        for sock in (first, second):
            sock.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]

def run(kafka, on_boundary=lambda db, topic, offset: None):
    env = {**os.environ, "KAFKA_OPTS": "-XX:-UseBASE64Intrinsics",
           "KAFKA_HEAP_OPTS": "-Xms128m -Xmx256m"}
    with tempfile.TemporaryDirectory(prefix="midnight-kafka-") as dirname:
        work = Path(dirname)
        external, controller = ports()
        endpoint = f"127.0.0.1:{external}"
        config = work / "server.properties"
        config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://{endpoint},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://{endpoint}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={work / "kraft"}
num.partitions=1
auto.create.topics.enable=false
offsets.topic.replication.factor=1
group.initial.rebalance.delay.ms=0
""")
        storage = kafka / "bin/kafka-storage.sh"
        cluster = subprocess.check_output([storage, "random-uuid"], text=True, env=env, timeout=15).strip()
        subprocess.run([storage, "format", "-t", cluster, "-c", config],
                       env=env, check=True, timeout=25, capture_output=True)
        broker_log = work / "broker.log"
        db = work / "ledger.sqlite3"
        with broker_log.open("w") as log:
            broker = subprocess.Popen([kafka / "bin/kafka-server-start.sh", config],
                                      env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 35
                while True:
                    if broker.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("broker failed to start")
                    try:
                        with socket.create_connection(("127.0.0.1", external), timeout=0.5):
                            break
                    except OSError:
                        time.sleep(0.2)
                admin = AdminClient({"bootstrap.servers": endpoint})
                topic = NewTopic(TOPIC, num_partitions=1, replication_factor=1)
                admin.create_topics([topic], operation_timeout=15)[TOPIC].result(20)
                assert list(admin.list_topics(topic=TOPIC, timeout=10).topics[TOPIC].partitions) == [0]
                producer = Producer({"bootstrap.servers": endpoint, "enable.idempotence": True})
                def publish(events, start):
                    results = []
                    def collect(err, msg):
                        results.append((err, msg.partition(), msg.offset()))
                    for event in events:
                        producer.produce(TOPIC, key=event.order_id, value=json.dumps(asdict(event)),
                                         on_delivery=collect)
                    assert producer.flush(15) == 0
                    assert results == [(None, 0, n) for n in range(start, start + len(events))]
                def committed():
                    client = consumer(endpoint)
                    try:
                        results = client.committed([TopicPartition(TOPIC, 0)], timeout=10)
                        return acknowledged_offsets(TOPIC, (0,), results)[0]
                    finally:
                        client.close()
                def attempt(size, crash, expected_rc, expected):
                    child = subprocess.run([sys.executable, __file__, "consume", endpoint,
                                            db, str(size), str(crash)], text=True,
                                           capture_output=True, timeout=40)
                    assert child.returncode == expected_rc, child
                    entries = [json.loads(line) for line in child.stdout.splitlines()]
                    got = [(r["offset"], r["accepted"], r["unique_events"], r["net_cents"]) for r in entries]
                    assert got == expected, (got, expected)
                    print(child.stdout, end="")
                    with closing(sqlite3.connect(db)) as readback:
                        assert snapshot(readback)["net_cents"] == expected[-1][-1]
                publish(incident(), 0)
                attempt(4, 3, CRASH, [(0,1,1,6500),(1,1,2,11000),(2,0,2,11000),(3,1,3,9500)])
                assert committed() == 3
                print("CRASH: durable $95.00, committed next offset 3", flush=True)
                attempt(1, -1, 0, [(3,0,3,9500)])
                assert committed() == 4
                print("RESTART: same record delivered again, $95.00, next offset 4", flush=True)
                late = Event("refund-2", "ord-2", "refund", 3000, "2026-11-23T05:59:59Z")
                publish([late], 4)
                attempt(1, 4, CRASH, [(4,1,4,6500)])
                assert committed() == 4
                print("LATE: new refund produced after original batch; durable $65.00, not yet acknowledged")
                on_boundary(db, TOPIC, committed())
                attempt(1, -1, 0, [(4,0,4,6500)])
                assert committed() == 5
                print("REFUND RESTART: same record delivered again, $65.00, next offset 5")
                publish([late], 5)
                attempt(1, -1, 0, [(5,0,4,6500)])
                assert committed() == 6
                print("REFUND DUPLICATE: same business ID at new offset 5, $65.00, next offset 6")
                on_boundary(db, TOPIC, committed())
                del producer, admin
            except BaseException:
                print(broker_log.read_text()[-12000:], file=sys.stderr)
                raise
            finally:
                if broker.poll() is None:
                    broker.terminate()
                    try:
                        broker.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        broker.kill()
                        broker.wait(timeout=5)

if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run with assertions enabled (do not use Python -O).")
    if len(sys.argv) == 2:
        run(Path(sys.argv[1]).resolve())
    elif len(sys.argv) == 6 and sys.argv[1] == "consume":
        consume(sys.argv[2], Path(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
    else:
        raise SystemExit("usage: kafka_restart.py KAFKA_HOME")
