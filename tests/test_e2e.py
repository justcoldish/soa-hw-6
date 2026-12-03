import json
import os
import time
import urllib.request
from uuid import uuid4

from cassandra.cluster import Cluster
from confluent_kafka import Consumer

session = Cluster(os.environ["CASSANDRA_HOSTS"].split(",")).connect("warehouse")
run = uuid4().hex[:8]


def send(event_type, schema_version=2, **fields):
    body = json.dumps({"event_type": event_type, **fields}).encode()
    request = urllib.request.Request(f"http://wms:8000/events?schema_version={schema_version}", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request) as response:
        return json.load(response)["event_id"]


def wait(query, params, expected):
    for _ in range(60):
        rows = [tuple(r) for r in session.execute(query, params)]
        if rows == expected:
            return
        time.sleep(0.5)
    raise AssertionError(f"{query} {params}: {rows} != {expected}")


def zone(product, zone_id, available, reserved=0):
    wait("SELECT available, reserved FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s",
         [product, zone_id], [(available, reserved)])


def totals(product, available, reserved=0):
    wait("SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = %s LIMIT 1",
         [product], [(available, reserved)])


# уникальные товары и зоны изолируют прогоны друг от друга
sku, a, b = f"SKU-001-{run}", f"ZONE-A-{run}", f"ZONE-B-{run}"
send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=100)
zone(sku, a, 100)
totals(sku, 100)
wait("SELECT product_id, available FROM inventory_by_zone WHERE zone_id = %s", [a], [(sku, 100)])
send("PRODUCT_RESERVED", product_id=sku, zone_id=a, quantity=30)
zone(sku, a, 70, 30)
send("PRODUCT_MOVED", product_id=sku, zone_id=a, to_zone_id=b, quantity=20)
zone(sku, a, 50, 30)
zone(sku, b, 20)
send("PRODUCT_SHIPPED", product_id=sku, zone_id=a, quantity=10)
zone(sku, a, 40, 30)
order = f"ORDER-{run}"
send("ORDER_CREATED", order_id=order, items=[{"product_id": sku, "zone_id": a, "quantity": 15}])
zone(sku, a, 25, 45)
send("ORDER_COMPLETED", order_id=order)
zone(sku, a, 25, 30)
totals(sku, 45, 30)
wait("SELECT DISTINCT status FROM orders WHERE order_id = %s", [order], [("COMPLETED",)])
print("ok: scenario 1, warehouse cycle, all three inventory tables agree")

sku = f"SKU-002-{run}"
event = {"event_id": str(uuid4()), "product_id": sku, "zone_id": a, "quantity": 50}
send("PRODUCT_RECEIVED", **event)
send("PRODUCT_RECEIVED", **event)
send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=1)
zone(sku, a, 51)
print("ok: scenario 2, duplicate event_id applied once")

sku = f"SKU-004-{run}"
send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=100, timestamp="2026-01-01T12:00:00Z")
send("PRODUCT_SHIPPED", product_id=sku, zone_id=a, quantity=20, timestamp="2026-01-01T12:05:00Z")
send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=50, timestamp="2026-01-01T12:02:00Z")
send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=1, timestamp="2026-01-01T12:10:00Z")
zone(sku, a, 81)
print("ok: scenario 4, older event ignored")

sku = f"SKU-005-{run}"
bad = send("PRODUCT_SHIPPED", product_id=sku, zone_id=a, quantity=-5)
send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=7)
zone(sku, a, 7)
dlq = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "group.id": f"test-{run}", "auto.offset.reset": "earliest"})
dlq.subscribe(["warehouse-events-dlq"])
deadline = time.monotonic() + 30
while time.monotonic() < deadline:
    msg = dlq.poll(1)
    if msg and not msg.error() and (record := json.loads(msg.value()))["original_event"]["event_id"] == bad:
        break
else:
    raise AssertionError("invalid event not found in DLQ")
assert record["error_code"] == "VALIDATION_ERROR" and "-5" in record["error_reason"], record
assert {"partition", "offset"} <= record["kafka_metadata"].keys() and record["failed_at"], record
dlq.close()
print("ok: scenario 5, invalid event in DLQ, next event processed")

sku = f"SKU-008-{run}"
v1 = send("PRODUCT_RECEIVED", schema_version=1, product_id=sku, zone_id=a, quantity=10, supplier_id="ignored")
v2 = send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=5, supplier_id="SUP-001")
zone(sku, a, 15)
rows = dict(session.execute("SELECT event_id, supplier_id FROM events_by_product WHERE product_id = %s", [sku]))
assert rows == {v1: None, v2: "SUP-001"}, rows
print("ok: scenario 8, V1 and V2 in one topic, supplier_id only from V2")
