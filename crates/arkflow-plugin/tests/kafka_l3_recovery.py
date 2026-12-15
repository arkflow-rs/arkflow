#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise an actual ArkFlow Kafka L3 crash and replay. See kafka_l3_recovery.md."""

import argparse
import base64
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import select
import signal
import socket
import socketserver
import struct
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
import uuid

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

LOCAL = "127.0.0.1"
SOURCE, SINK = "orders", "orders-copy"
GROUP, TX = "arkflow-eos-l3", "arkflow-orders-copy-l3-0"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def endpoint(port):
    return f"{LOCAL}:{port}"


def free_ports(n):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(n)]
        for sock in sockets:
            sock.bind((LOCAL, 0))
        return [sock.getsockname()[1] for sock in sockets]


class CommitGate(socketserver.ThreadingTCPServer):
    """Loopback-only fixture. The broker has a separate direct observer listener."""
    daemon_threads = True

    def __init__(self, after_commit):
        super().__init__((LOCAL, 0), KafkaConnection)
        self.backend = None
        self.after_commit = after_commit
        self.armed = threading.Event()
        self.offset_sent = threading.Event()
        self.held = threading.Event()
        self.release = threading.Event()

    def intercept(self, request, header, broker):
        if not self.armed.is_set():
            return False
        # Apache Kafka TxnOffsetCommit=28, EndTxn=26. The fixture uses
        # librdkafka: no tagged fields follow the commit bit except the
        # empty tag buffer in flexible EndTxn v3+. Unknown frames fail closed
        # at the test deadline, not via a presumed successful crash.
        api, version = struct.unpack_from(">hh", request)
        if api == 28 and TX.encode() in request:
            print(f"gate: TxnOffsetCommit v{version} forwarded toward Kafka", flush=True)
            self.offset_sent.set()
        if api != 26 or TX.encode() not in request:
            return False
        suffix = b"\x01\x00" if version >= 3 else b"\x01"
        if not 0 <= version <= 5 or not request.endswith(suffix):
            return False
        if self.after_commit:
            # Send exactly this request, but keep this connection out of the
            # response pump. The direct observers must prove broker commit
            # before SIGKILL; the writer can never see the EndTxn response.
            broker.sendall(header + request)
            print(f"gate: EndTxn v{version} sent for {TX}; response held", flush=True)
        else:
            print(f"gate: EndTxn v{version} commit held for {TX}", flush=True)
        self.held.set()
        self.release.wait(60)
        return True  # Never relay a held request/response, even on teardown.


class KafkaConnection(socketserver.BaseRequestHandler):
    def handle(self):
        client = self.request
        gate = self.server
        try:
            with socket.create_connection((LOCAL, gate.backend), timeout=10) as broker:
                with client.makefile("rb", buffering=0) as reader:
                    while True:
                        ready, _, _ = select.select([client, broker], [], [], 10)
                        if broker in ready:
                            response = broker.recv(65536)
                            if not response:
                                return
                            client.sendall(response)
                        if client in ready:
                            header = read_exact(reader, 4)
                            size = struct.unpack(">i", header)[0]
                            if not 4 <= size <= 2**20:
                                return
                            request = read_exact(reader, size)
                            if gate.intercept(request, header, broker):
                                return
                            broker.sendall(header + request)
        except (EOFError, OSError):
            # ArkFlow is deliberately killed, disconnecting all its sockets.
            return


def read_exact(reader, size):
    data = bytearray()
    while len(data) < size:
        block = reader.read(size - len(data))
        if not block:
            raise EOFError
        data.extend(block)
    return data


@contextmanager
def process(argv, folder, name, env=None):
    with (folder / name).open("wb") as log:
        child = subprocess.Popen(argv, cwd=folder, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=10)


def live(child):
    check(child.poll() is None, f"{child.args[0]} exited unexpectedly: {child.returncode}")


def broker_config(folder, direct, backend, proxy, controller):
    config = folder / "server.properties"
    config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers={endpoint(controller)}
listeners=DIRECT://{endpoint(direct)},ENGINE://{endpoint(backend)},CONTROLLER://{endpoint(controller)}
advertised.listeners=DIRECT://{endpoint(direct)},ENGINE://{endpoint(proxy)}
inter.broker.listener.name=DIRECT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,ENGINE:PLAINTEXT
log.dirs={folder / 'data'}
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.state.log.num.partitions=1
auto.create.topics.enable=false
group.initial.rebalance.delay.ms=0
""")
    return config


def arkflow_config(folder, proxy, batch, negative):
    pipeline = '[{type: sql, query: "SELECT * FROM flow WHERE id >= 0"}]' if negative == "processor" else "[]"
    config = folder / "arkflow.yaml"
    config.write_text(f"""logging:
  level: info
health_check:
  address: 127.0.0.1:0
  observability:
    address: 127.0.0.1:0
streams:
  - id: kafka-l3-crash
    input:
      type: kafka
      brokers: ["{endpoint(proxy)}"]
      topics: [{SOURCE}]
      consumer_group: {GROUP}
      start_from_latest: false
      transactional_offsets: true
      batch_max_rows: {2 if batch else 1}
      codec: {{type: json}}
    pipeline:
      processors: {pipeline}
    output:
      type: kafka
      brokers: ["{endpoint(proxy)}"]
      topic: {{type: value, value: {SINK}}}
      exactly_once: true
      transactional_id: {TX}
      offset_commit_group: {GROUP}
      codec: {{type: json}}
""")
    if negative == "shared-writer":
        # Keep an extra committer alive for this group, without another
        # source delivery or a competing consumer for the orders partition.
        with config.open("a") as stream:
            stream.write(f"""  - id: kafka-l3-idle-writer
    input:
      type: kafka
      brokers: ["{endpoint(proxy)}"]
      topics: [idle]
      consumer_group: idle-reader
      start_from_latest: false
      codec: {{type: json}}
    pipeline:
      processors: []
    output:
      type: kafka
      brokers: ["{endpoint(proxy)}"]
      topic: {{type: value, value: {SINK}}}
      exactly_once: true
      transactional_id: {TX}-idle
      offset_commit_group: {GROUP}
      codec: {{type: json}}
""")
    return config


def wait_until(child, ready, description, seconds=100):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        live(child)
        if ready():
            return
        time.sleep(0.15)
    raise TimeoutError(f"Timed out: {description}")


def accepting(port):
    try:
        with socket.create_connection((LOCAL, port), timeout=1):
            return True
    except OSError:
        return False


def send(producer, *numbers, tombstone=None):
    ack = []
    for number in numbers:
        payload = None if number == tombstone else json.dumps({"id": number}).encode()
        producer.produce(SOURCE, payload, key=b"deleted" if payload is None else None, partition=0,
                         on_delivery=lambda err, msg, n=number: ack.append((err, n, msg.offset())))
    check(producer.flush(10) == 0 and ack == [(None, n, n) for n in numbers],
          f"input delivery {numbers}: {ack}")
    for _, number, offset in ack:
        label = "tombstone" if number == tombstone else f"id={number}"
        print(f"{SOURCE}[0] {label} offset={offset}", flush=True)


def snapshot(consumer, phase=None, expected_offsets=None):
    """Read the entire visible prefix, including duplicates, up to broker EOF."""
    consumer.assign([TopicPartition(SINK, 0, 0)])
    ids, offsets = [], []
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        row = consumer.poll(0.5)
        if row is None:
            continue
        if row.error():
            if row.error().code() == KafkaError._PARTITION_EOF:
                if phase is not None:
                    print(f"{phase} {SINK}[0] (id,offset)={list(zip(ids, offsets))}", flush=True)
                if expected_offsets is not None:
                    check(offsets == expected_offsets, f"{phase}: unexpected Kafka offsets {offsets}")
                return ids
            raise KafkaException(row.error())
        ids.append(json.loads(row.value())["id"])
        offsets.append(row.offset())
    raise TimeoutError(f"No partition EOF; observed {ids}")


def group_position(observer):
    tp, = observer.committed([TopicPartition(SOURCE, 0)], timeout=6)
    if tp.error:
        raise KafkaException(tp.error)
    return tp.offset


def exercise(stack, argv, folder, direct, gate, control, batch, negative):
    common = {"bootstrap.servers": endpoint(direct)}
    admin = AdminClient(common)
    topics = [SOURCE, SINK] + (["idle"] if negative == "shared-writer" else [])
    futures = admin.create_topics([NewTopic(t, 1, 1) for t in topics], request_timeout=20)
    for result in futures.values():
        result.result(timeout=25)
    producer = Producer({**common, "linger.ms": 50})
    consumers = []
    for group, isolation in [("visible", "read_committed"), ("physical", "read_uncommitted"),
                             (GROUP, "read_uncommitted")]:
        consumer = Consumer({**common, "group.id": group, "isolation.level": isolation,
                             "enable.auto.commit": False, "enable.auto.offset.store": False,
                             "enable.partition.eof": True, "fetch.wait.max.ms": 100})
        consumers.append(consumer)
        stack.callback(consumer.close)
    committed, physical, observer = consumers

    def witness(phase, expected, expected_offsets=None):
        actual = (snapshot(committed, f"{phase}.read_committed", expected_offsets),
                  snapshot(physical, f"{phase}.read_uncommitted"), group_position(observer))
        print(f"{phase}: committed={actual[0]}, uncommitted={actual[1]}, next={actual[2]}", flush=True)
        check(actual == expected, f"{phase}: expected {expected}, got {actual}")

    def settled(number):
        # Transaction markers arrive independently at the two partitions.
        return group_position(observer) >= number + 1 and number in snapshot(committed)

    first = stack.enter_context(process(argv, folder, "first.log"))
    if negative == "tombstone":
        # EndTxn markers consume log offsets. Two adjacent output offsets
        # prove that the two data rows committed together, not in two reads.
        send(producer, 0, 1, 2, tombstone=1)
        wait_until(first, lambda: snapshot(committed) == [0, 2] and group_position(observer) >= 0,
                   "mixed data and deletion marker at the conservative frontier", seconds=30)
        witness("mixed", ([0, 2], [0, 2], 0), expected_offsets=[0, 1])
        send(producer, 3)
        wait_until(first, lambda: settled(3), "uninterrupted delivery after a mixed batch", seconds=30)
        witness("resumed", ([0, 2, 3], [0, 2, 3], 4))
        return
    send(producer, 0)
    if negative:
        # Negative controls: neither a filter passing every row nor a
        # shared writer may commit the current unacknowledged delivery.
        wait_until(first, lambda: snapshot(committed) == [0], "first conservative output", seconds=30)
        send(producer, 1)
        wait_until(first, lambda: settled(0) and snapshot(committed) == [0, 1],
                   "conservative output and prior acknowledged offset")
        witness(negative, ([0, 1], [0, 1], 1))
        return
    wait_until(first, lambda: settled(0), "first committed order and offset")
    witness("first", ([0], [0], 1))
    send(producer, 1)
    wait_until(first, lambda: settled(1), "first acknowledged offset")
    witness("warmup", ([0, 1], [0, 1], 2))

    # In batch mode both orders must be physical at the FIRST held
    # EndTxn. Two independent one-row transactions cannot satisfy this.
    in_flight = [2, 3] if batch else [2]
    prefix = [0, 1] + in_flight
    tail = len(prefix)
    expected = prefix + [tail]
    if not control:
        gate.armed.set()
    send(producer, *in_flight)
    if control:
        wait_until(first, lambda: settled(in_flight[-1]), "committing the next batch")
        send(producer, tail)
        wait_until(first, lambda: settled(tail), "committing the final order")
        witness("control", (expected, expected, tail + 1))
        return

    wait_until(first, gate.held.is_set, "intercepting EndTxn(commit)", seconds=30)
    check(gate.offset_sent.is_set(), "expected TxnOffsetCommit before EndTxn")
    if gate.after_commit:
        wait_until(first, lambda: settled(in_flight[-1]), "broker commit while response held", seconds=15)
        boundary = (prefix, prefix, tail)
    else:
        boundary = ([0, 1], prefix, 2)
    witness("held", boundary)
    live(first)
    first.kill()
    check(first.wait(timeout=10) == -signal.SIGKILL, "expected SIGKILL")
    print(f"SIGKILL pid={first.pid} status={first.returncode}", flush=True)
    gate.armed.clear()
    gate.release.set()
    witness("killed", boundary)

    second = stack.enter_context(process(argv, folder, "restart.log"))
    wait_until(second, lambda: settled(in_flight[-1]), "recovering the in-flight batch")
    send(producer, tail)
    wait_until(second, lambda: settled(tail), "committing the recovered range")
    live(second)
    physical_ids = expected if gate.after_commit else prefix + in_flight + [tail]
    witness("recovered", (expected, physical_ids, tail + 1))


def run(arkflow, kafka, folder, control, after_commit, batch, negative):
    with ExitStack() as stack:
        gate = stack.enter_context(CommitGate(after_commit))
        direct, backend, controller = free_ports(3)
        gate.backend = backend
        proxy = gate.server_address[1]
        threading.Thread(target=gate.serve_forever, daemon=True).start()
        stack.callback(gate.shutdown)
        stack.callback(gate.release.set)
        config = arkflow_config(folder, proxy, batch or negative == "tombstone", negative)
        argv = [arkflow, "--config", config]
        subprocess.run([*argv, "--validate"], cwd=folder, check=True, timeout=15)
        server = broker_config(folder, direct, backend, proxy, controller)
        env = {**os.environ, "LOG_DIR": str(folder / "logs"),
               "KAFKA_HEAP_OPTS": "-Xms128m -Xmx384m -XX:ActiveProcessorCount=2"}
        cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        subprocess.run([kafka / "bin/kafka-storage.sh", "format", "--standalone", "-t", cluster_id,
                        "-c", server], cwd=folder, env=env, check=True, timeout=45)
        broker = stack.enter_context(process([kafka / "bin/kafka-server-start.sh", server],
                                             folder, "broker.log", env))
        wait_until(broker, lambda: accepting(direct), "starting Kafka", seconds=45)
        exercise(stack, argv, folder, direct, gate, control, batch, negative)
        live(broker)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arkflow", type=Path, required=True, help="path to the Kafka-enabled engine")
    parser.add_argument("--kafka-home", type=Path, required=True, help="unpacked Kafka 4.2.2 distribution")
    parser.add_argument("--batch", action="store_true", help="two source records in the gated transaction")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--after-commit", action="store_true", help="kill after commit, before EndTxn reply")
    mode.add_argument("--processor-control", dest="negative", action="store_const", const="processor",
                      help="negative test for the legacy clamp")
    mode.add_argument("--tombstone-control", dest="negative", action="store_const", const="tombstone",
                      help="mixed data/null/data batch")
    mode.add_argument("--shared-writer-control", dest="negative", action="store_const", const="shared-writer",
                      help="two live group writers")
    mode.add_argument("--control", action="store_true", help="same orders, no crash or restart")
    parser.add_argument("--require-exactly-once", action="store_true",
                        help="backwards-compatible alias; all runs now require exact delivery")
    args = parser.parse_args()
    if args.negative and (args.require_exactly_once or args.batch):
        parser.error("conservative-path controls select their own batch size and are not EOS tests")
    with TemporaryDirectory(prefix="arkflow-l3-") as temp:
        folder = Path(temp).resolve()
        try:
            run(args.arkflow.resolve(), args.kafka_home.resolve(), folder,
                args.control, args.after_commit, args.batch, args.negative)
        except Exception:
            for path in sorted(folder.glob("*.log")):
                print(f"{path.name}:\n{path.read_text(errors='replace')[-2500:]}", flush=True)
            raise
    if args.negative == "tombstone":
        print("PASS (mixed control): [0,2] clamped next=0; [0,2,3] resumed direct next=4.")
        return
    if args.negative == "shared-writer":
        print("PASS (shared writer control): two active group writers retained conservative next=1.")
        return
    if args.negative == "processor":
        print("PASS (negative control only): SQL stage retained the conservative next=1 after two outputs.")
        return
    mode = "control" if args.control else "after-commit" if args.after_commit else "before-commit"
    count = 5 if args.batch else 4
    print(f"PASS ({mode}): direct single-partition fixture only; committed IDs 0..{count-1} once, next={count}.")


if __name__ == "__main__":
    main()
