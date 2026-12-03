import logging
import os
from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

import uvicorn
from confluent_kafka import KafkaException, Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger()
TOPIC = "warehouse-events"
SUBJECT = f"{TOPIC}-value"

registry = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]})
registry.set_compatibility(SUBJECT, "BACKWARD")
serializers = {}
for version in (1, 2):
    # реестр отклонит схему, если она ломает BACKWARD совместимость с предыдущей
    schema = registry.register_schema_full_response(SUBJECT, Schema(open(f"event_v{version}.avsc").read(), "AVRO"))
    log.info("schema v%d: subject %s version %d id %d", version, SUBJECT, schema.version, schema.schema_id)
    serializers[version] = AvroSerializer(registry, schema.schema.schema_str, conf={"auto.register.schemas": False})
producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "acks": "all", "enable.idempotence": True})
app = FastAPI(title="WMS Service")

EventType = Literal["PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED", "PRODUCT_RELEASED",
                    "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED"]


class Item(BaseModel):
    product_id: str
    zone_id: str
    quantity: int


# бизнес-правила проверяет consumer, иначе кривое событие не дойдет до DLQ
class Event(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: EventType
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    product_id: str | None = None
    zone_id: str | None = None
    to_zone_id: str | None = None
    quantity: int | None = None
    order_id: str | None = None
    items: list[Item] = []
    supplier_id: str | None = None


@app.post("/events")
def post_event(event: Event, schema_version: int = Query(2, ge=1, le=2)):
    value = serializers[schema_version](event.model_dump(), SerializationContext(TOPIC, MessageField.VALUE))
    result = []
    # ключ product_id: события товара идут по порядку в одной партиции
    producer.produce(TOPIC, key=event.product_id or event.order_id, value=value, on_delivery=lambda err, msg: result.append(err))
    producer.flush()
    if result[0]:
        raise HTTPException(503, str(KafkaException(result[0])))
    log.info("published %s %s v%d", event.event_id, event.event_type, schema_version)
    return {"event_id": event.event_id, "schema_version": schema_version}


uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)
