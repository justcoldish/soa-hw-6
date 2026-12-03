import json
import logging
import os
import signal
import threading
import time
import traceback
from collections import defaultdict
from datetime import UTC, datetime

import uvicorn
from cassandra import ConsistencyLevel, CoordinationFailure, OperationTimedOut, Timeout, Unavailable
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger()
TOPIC, DLQ = "warehouse-events", "warehouse-events-dlq"
CASSANDRA_DOWN = (Unavailable, Timeout, CoordinationFailure, OperationTimedOut, NoHostAvailable)

LAG = Gauge("consumer_lag", "Latest offset minus committed offset", ["partition"])
PROCESSED = Counter("events_processed_total", "Processed events", ["event_type", "result"])
DURATION = Histogram("event_processing_duration_seconds", "Event processing time")
WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra requests")

# QUORUM на чтение и запись: R + W > RF, чтение перед записью всегда видит последнее состояние
profile = ExecutionProfile(load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1")),
                           consistency_level=ConsistencyLevel.QUORUM)
session = Cluster(os.environ["CASSANDRA_HOSTS"].split(","), protocol_version=5, execution_profiles={EXEC_PROFILE_DEFAULT: profile}).connect()
SEEN = session.prepare("SELECT event_id FROM warehouse.processed_events WHERE event_id = ?")
GET_ZONE = session.prepare("SELECT available, reserved, last_event_at FROM warehouse.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?")
GET_TOTAL = session.prepare("SELECT total_available, total_reserved FROM warehouse.inventory_by_product WHERE product_id = ? LIMIT 1")
GET_ORDER = session.prepare("SELECT status, product_id, zone_id, quantity FROM warehouse.orders WHERE order_id = ?")
PUT_PRODUCT_ZONE = session.prepare(
    "INSERT INTO warehouse.inventory_by_product_zone (product_id, zone_id, available, reserved, last_event_at) VALUES (?, ?, ?, ?, ?)")
PUT_PRODUCT = session.prepare("INSERT INTO warehouse.inventory_by_product (product_id, zone_id, available, reserved) VALUES (?, ?, ?, ?)")
PUT_TOTAL = session.prepare("UPDATE warehouse.inventory_by_product SET total_available = ?, total_reserved = ? WHERE product_id = ?")
PUT_ZONE = session.prepare("INSERT INTO warehouse.inventory_by_zone (zone_id, product_id, available, reserved) VALUES (?, ?, ?, ?)")
PUT_ORDER = session.prepare(
    "INSERT INTO warehouse.orders (order_id, line, status, created_at, product_id, zone_id, quantity) VALUES (?, ?, 'CREATED', ?, ?, ?, ?)")
COMPLETE_ORDER = session.prepare("UPDATE warehouse.orders SET status = 'COMPLETED' WHERE order_id = ?")
PUT_HISTORY = session.prepare("""INSERT INTO warehouse.events_by_product
    (product_id, event_at, event_id, event_type, zone_id, to_zone_id, quantity, order_id, supplier_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""")
MARK_PROCESSED = session.prepare("INSERT INTO warehouse.processed_events (event_id, event_type, processed_at) VALUES (?, ?, toTimestamp(now()))")

kafka = os.environ["KAFKA_BOOTSTRAP"]
consumer = Consumer({"bootstrap.servers": kafka, "group.id": "warehouse-state-consumer",
                     "enable.auto.commit": False, "auto.offset.reset": "earliest"})
dlq = Producer({"bootstrap.servers": kafka, "acks": "all", "enable.idempotence": True})
# без схемы читателя событие приходит в схеме писателя, у V1 нет поля supplier_id
deserialize = AvroDeserializer(SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]}))
paused, stopping = threading.Event(), threading.Event()
app = FastAPI(title="Consumer Service")

# знаки изменения available и reserved на quantity
SIGNS = {"PRODUCT_RECEIVED": (1, 0), "PRODUCT_SHIPPED": (-1, 0), "PRODUCT_RESERVED": (-1, 1), "PRODUCT_RELEASED": (1, -1),
         "INVENTORY_COUNTED": (0, 0), "ORDER_CREATED": (-1, 1), "ORDER_COMPLETED": (0, -1)}


class Rejected(Exception):
    def __init__(self, code, reason):
        super().__init__(reason)
        self.code = code


def process(event, version):
    if session.execute(SEEN, [event["event_id"]]).one():
        return "duplicate"
    kind, order_id = event["event_type"], event["order_id"]
    at = event["timestamp"].replace(tzinfo=None)
    if kind.startswith("ORDER_"):
        if not order_id:
            raise Rejected("VALIDATION_ERROR", "order_id is required")
        order = session.execute(GET_ORDER, [order_id]).all()
        if kind == "ORDER_CREATED" and order:
            raise Rejected("INVALID_ORDER", f"Order {order_id} already exists")
        if kind == "ORDER_COMPLETED" and (not order or order[0].status != "CREATED"):
            raise Rejected("INVALID_ORDER", f"Order {order_id} not found or not in status CREATED")
    if kind == "ORDER_COMPLETED":
        lines = [(r.product_id, r.zone_id, r.quantity, SIGNS[kind]) for r in order]
    elif kind == "ORDER_CREATED":
        lines = [(i["product_id"], i["zone_id"], i["quantity"], SIGNS[kind]) for i in event["items"]]
    elif kind == "PRODUCT_MOVED":
        lines = [(event["product_id"], event["zone_id"], event["quantity"], (-1, 0)),
                 (event["product_id"], event["to_zone_id"], event["quantity"], (1, 0))]
    else:
        lines = [(event["product_id"], event["zone_id"], event["quantity"], SIGNS[kind])]
    if not lines:
        raise Rejected("VALIDATION_ERROR", "Order has no items")

    before, after = {}, {}
    for product, zone, quantity, (da, dr) in lines:
        if not product or not zone:
            raise Rejected("VALIDATION_ERROR", "product_id and zone_id are required")
        minimum = 0 if kind == "INVENTORY_COUNTED" else 1
        if quantity is None or quantity < minimum:
            raise Rejected("VALIDATION_ERROR", f"Invalid quantity: {quantity} (must be >= {minimum})")
        if (product, zone) not in before:
            row = session.execute(GET_ZONE, [product, zone]).one()
            # событие старше последнего примененного к этому остатку не должно затереть более новое состояние
            if row and at < row.last_event_at:
                return "stale"
            before[product, zone] = after[product, zone] = (row.available, row.reserved) if row else (0, 0)
        a, r = after[product, zone]
        after[product, zone] = (quantity if kind == "INVENTORY_COUNTED" else a + da * quantity, r + dr * quantity)

    # logged batch: все таблицы одного события обновляются атомарно вместе с отметкой об обработке
    batch = BatchStatement(BatchType.LOGGED)
    deltas = defaultdict(lambda: [0, 0])
    for (product, zone), (a, r) in after.items():
        if a < 0 or r < 0:
            raise Rejected("INSUFFICIENT_STOCK", f"{product} in {zone} would become available={a} reserved={r}")
        deltas[product][0] += a - before[product, zone][0]
        deltas[product][1] += r - before[product, zone][1]
        batch.add(PUT_PRODUCT_ZONE, [product, zone, a, r, at])
        batch.add(PUT_PRODUCT, [product, zone, a, r])
        batch.add(PUT_ZONE, [zone, product, a, r])
    # V2 добавила supplier_id, у V1 его нет и колонка остается null
    supplier_id = event["supplier_id"] if version == 2 else None
    for product, (da, dr) in deltas.items():
        total_available, total_reserved = session.execute(GET_TOTAL, [product]).one() or (0, 0)
        batch.add(PUT_TOTAL, [total_available + da, total_reserved + dr, product])
        batch.add(PUT_HISTORY, [product, at, event["event_id"], kind, event["zone_id"], event["to_zone_id"], event["quantity"],
                                order_id, supplier_id])
    if kind == "ORDER_CREATED":
        for line, item in enumerate(event["items"]):
            batch.add(PUT_ORDER, [order_id, line, at, item["product_id"], item["zone_id"], item["quantity"]])
    if kind == "ORDER_COMPLETED":
        batch.add(COMPLETE_ORDER, [order_id])
    batch.add(MARK_PROCESSED, [event["event_id"], kind])
    session.execute(batch)
    return "applied"


def send_to_dlq(msg, event, error):
    code = error.code if isinstance(error, Rejected) else "DESERIALIZATION_ERROR" if event is None else "PROCESSING_ERROR"
    record = {
        "original_event": event if event is not None else (msg.value() or b"").hex(),
        "error_reason": str(error),
        "error_code": code,
        "stacktrace": None if isinstance(error, Rejected) else traceback.format_exc(),
        "failed_at": datetime.now(UTC).isoformat(),
        "kafka_metadata": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
    }
    result = []
    dlq.produce(DLQ, key=msg.key(), value=json.dumps(record, default=datetime.isoformat), on_delivery=lambda err, m: result.append(err))
    dlq.flush()
    # без DLQ коммитить нельзя: процесс падает, а после рестарта событие придет снова
    if result[0]:
        raise KafkaException(result[0])
    return code


def handle(msg):
    started, event, version = time.monotonic(), None, None
    try:
        event = deserialize(msg.value(), SerializationContext(TOPIC, MessageField.VALUE))
        version = 2 if "supplier_id" in event else 1
        while True:
            try:
                result = process(event, version)
                break
            except CASSANDRA_DOWN as e:
                # недоступность Cassandra временная: не DLQ, а повтор до успеха
                WRITE_ERRORS.inc()
                log.warning("cassandra error, retrying event %s: %s", event["event_id"], e)
                time.sleep(1)
    except Exception as e:
        result = "dlq"
        log.warning("partition=%d offset=%d to DLQ: %s %s", msg.partition(), msg.offset(), send_to_dlq(msg, event, e), e)
    info = event or {}
    PROCESSED.labels(info.get("event_type", "UNKNOWN"), result).inc()
    DURATION.observe(time.monotonic() - started)
    log.info("event_id=%s event_type=%s v%s partition=%d offset=%d: %s", info.get("event_id"), info.get("event_type"), version,
             msg.partition(), msg.offset(), result)


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health")
def health():
    # consumer нельзя трогать из другого потока: вызовы ждут poll основного цикла
    if time.monotonic() - kafka_ok_at > 15:
        raise HTTPException(503, "kafka unavailable")
    try:
        # чтение с QUORUM: без большинства нод записи тоже не пройдут
        session.execute("SELECT event_id FROM warehouse.processed_events LIMIT 1")
    except Exception as e:
        raise HTTPException(503, f"cassandra unavailable: {e}")
    return {"status": "ok"}


# на время демо lag растет без остановки контейнера, иначе вместе с ним пропадет и /metrics
@app.post("/pause")
def pause():
    paused.set()


@app.post("/resume")
def resume():
    paused.clear()


is_paused, lag_at, kafka_ok_at = False, 0.0, time.monotonic()
signal.signal(signal.SIGTERM, lambda *_: stopping.set())
threading.Thread(target=uvicorn.run, args=(app,), kwargs={"host": "0.0.0.0", "port": 8000, "access_log": False}, daemon=True).start()
consumer.subscribe([TOPIC], on_assign=lambda c, parts: log.info("assigned partitions %s", [p.partition for p in parts]))
while not stopping.is_set():
    if paused.is_set() != is_paused:
        is_paused = paused.is_set()
        (consumer.pause if is_paused else consumer.resume)(consumer.assignment())
        log.info("consumer %s", "paused" if is_paused else "resumed")
    if time.monotonic() - lag_at > 5:
        lag_at = time.monotonic()
        try:
            if assigned := consumer.assignment():
                for tp in consumer.committed(assigned, timeout=5):
                    low, high = consumer.get_watermark_offsets(tp, timeout=5, cached=False)
                    LAG.labels(tp.partition).set(high - (tp.offset if tp.offset >= 0 else low))
                kafka_ok_at = lag_at
        except KafkaException as e:
            log.warning("kafka unavailable: %s", e)
    msg = consumer.poll(1)
    if msg is None:
        continue
    if msg.error():
        log.warning("kafka: %s", msg.error())
        continue
    handle(msg)
    # at-least-once: offset коммитится только после записи в Cassandra или DLQ
    consumer.commit(message=msg, asynchronous=False)
consumer.close()
