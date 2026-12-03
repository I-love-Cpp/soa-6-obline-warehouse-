import argparse
import os
import random
import time
import urllib.request
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
SR_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = os.getenv("TOPIC", "warehouse-events")
HEALTH_URL = os.getenv("CONSUMER_HEALTH_URL", "http://consumer:8000/healthz")

NS = uuid.NAMESPACE_URL
BASE_MS = int(datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


def eid(name):
    return str(uuid.uuid5(NS, f"smart-warehouse/demo/{name}"))


def ev(name, etype, at_s, **kw):
    return {"event_id": eid(name), "event_type": etype,
            "occurred_at": BASE_MS + int(at_s * 1000), **kw}


DEMO = [
    ev("e01", "PRODUCT_RECEIVED", 0, product_id="SKU-001", zone_id="ZONE-A", quantity=100),
    ev("e02", "PRODUCT_RECEIVED", 60, product_id="SKU-002", zone_id="ZONE-A", quantity=50),
    ev("e03", "PRODUCT_RECEIVED", 120, product_id="SKU-001", zone_id="ZONE-B", quantity=30),
    ev("e04", "PRODUCT_RECEIVED", 150, product_id="SKU-001", zone_id="ZONE-C", quantity=40),
    ev("e05", "PRODUCT_RECEIVED", 160, product_id="SKU-002", zone_id="ZONE-C", quantity=20),
    ev("e06", "PRODUCT_MOVED", 180, product_id="SKU-001", from_zone_id="ZONE-A", to_zone_id="ZONE-B", quantity=20),
    ev("e07", "PRODUCT_RESERVED", 240, product_id="SKU-001", zone_id="ZONE-A", quantity=10, order_id="ORD-100"),
    ev("e08", "PRODUCT_RELEASED", 300, product_id="SKU-001", zone_id="ZONE-A", quantity=4, order_id="ORD-100"),
    ev("e09", "INVENTORY_COUNTED", 360, product_id="SKU-001", zone_id="ZONE-A", counted_quantity=70),
    ev("e10", "ORDER_CREATED", 420, order_id="ORD-200", items=[
        {"product_id": "SKU-001", "zone_id": "ZONE-C", "quantity": 10},
        {"product_id": "SKU-002", "zone_id": "ZONE-C", "quantity": 5}]),
    ev("e11", "ORDER_COMPLETED", 480, order_id="ORD-200"),
    ev("e12", "PRODUCT_SHIPPED", 540, product_id="SKU-002", zone_id="ZONE-A", quantity=15),
    ev("e12b", "PRODUCT_SHIPPED", 550, product_id="SKU-002", zone_id="ZONE-A", quantity=5),
    ev("e13", "PRODUCT_RECEIVED", 0, product_id="SKU-003", zone_id="ZONE-C", quantity=100),
    ev("e14", "PRODUCT_SHIPPED", 300, product_id="SKU-003", zone_id="ZONE-C", quantity=20),
    ev("e15", "PRODUCT_RECEIVED", 120, product_id="SKU-003", zone_id="ZONE-C", quantity=50),
]
BAD = [
    ev("e17", "PRODUCT_RECEIVED", 600, product_id="SKU-001", zone_id="ZONE-A", quantity=-5),
    ev("e18", "PRODUCT_SHIPPED", 600, product_id="SKU-002", zone_id="ZONE-A", quantity=9999),
]
FINAL = ev("e20", "PRODUCT_RECEIVED", 660, product_id="SKU-002", zone_id="ZONE-B", quantity=25)

EXPECTED = """
=== Ожидаемое состояние после demo ===
SKU-001: ZONE-A avail=70 res=6 | ZONE-B avail=50 res=0 | ZONE-C avail=30 res=0 | total avail=150 res=6
SKU-002: ZONE-A avail=30 res=0 | ZONE-B avail=25 res=0 | ZONE-C avail=15 res=0 | total avail=70  res=0
SKU-003: ZONE-C avail=80 res=0 (событие e15 +50 @12:02 проигнорировано как stale)
ORD-200: COMPLETED
DLQ: 3 сообщения (VALIDATION_ERROR, INSUFFICIENT_STOCK, DESERIALIZATION_ERROR)
Метрики: applied=16, duplicate=1, stale=1, dlq=3
"""


def wait_http(url, timeout_s=300):
    for _ in range(timeout_s // 2):
        try:
            with urllib.request.urlopen(url, timeout=3) as r:
                if r.status == 200:
                    return
        except Exception:
            pass
        time.sleep(2)
    raise SystemExit(f"Timeout waiting for {url}")


def make_serializer(sr, path):
    with open(path, encoding="utf-8") as f:
        schema_str = f.read()
    return AvroSerializer(schema_registry_client=sr, schema_str=schema_str,
                          to_dict=lambda obj, ctx: obj, conf={"auto.register.schemas": True})


def acked(err, msg):
    if err:
        raise RuntimeError(f"Delivery failed: {err}")


class WmsProducer:
    def __init__(self, serializer):
        self.p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
        self.ser = serializer

    def send(self, event, key, pace=0.15):
        self.p.produce(TOPIC, key=key,
                       value=self.ser(event, SerializationContext(TOPIC, MessageField.VALUE)),
                       on_delivery=acked)
        self.p.flush(10)
        print(f"sent {event['event_type']:<18} id={event['event_id'][:8]} key={key}", flush=True)
        time.sleep(pace)

    def send_raw(self, data, key):
        self.p.produce(TOPIC, key=key, value=data, on_delivery=acked)
        self.p.flush(10)
        print(f"sent RAW garbage ({len(data)} bytes) key={key}", flush=True)


def key_for(event):
    return event.get("product_id") or event.get("order_id") or "unknown"


def run_demo(sr, replay=False):
    wait_http(HEALTH_URL)
    prod = WmsProducer(make_serializer(sr, "schemas/warehouse_event_v1.avsc"))
    for e in DEMO:
        prod.send(e, key_for(e))
    prod.send(DEMO[0], key_for(DEMO[0]))
    for e in BAD:
        prod.send(e, key_for(e))
    prod.send_raw(b"this-is-not-avro", "SKU-BAD")
    prod.send(FINAL, key_for(FINAL))
    print("DEMO DONE" + (" (replay: состояние НЕ должно измениться)" if replay else EXPECTED), flush=True)


def run_load(sr, rate, duration):
    wait_http(HEALTH_URL)
    prod = WmsProducer(make_serializer(sr, "schemas/warehouse_event_v1.avsc"))
    products = [f"SKU-L{i:02d}" for i in range(1, 6)]
    caps = {"ZONE-A": 10000, "ZONE-B": 5000, "ZONE-C": 1000}
    zones = list(caps)
    stock, used = {}, dict.fromkeys(zones, 0)
    end, sent = time.time() + duration, 0
    while time.time() < end:
        p_, z = random.choice(products), random.choice(zones)
        have = stock.get((p_, z), 0)
        r = random.random()
        now = int(time.time() * 1000)
        if have == 0 or (r < 0.45 and used[z] + 10 <= caps[z]):
            q = random.randint(1, 10)
            e = {"event_id": str(uuid.uuid4()), "event_type": "PRODUCT_RECEIVED",
                 "occurred_at": now, "product_id": p_, "zone_id": z, "quantity": q}
            stock[(p_, z)] = have + q
            used[z] += q
        elif r < 0.75:
            q = random.randint(1, min(5, have))
            e = {"event_id": str(uuid.uuid4()), "event_type": "PRODUCT_SHIPPED",
                 "occurred_at": now, "product_id": p_, "zone_id": z, "quantity": q}
            stock[(p_, z)] = have - q
            used[z] -= q
        else:
            dst = random.choice([x for x in zones if x != z])
            q = random.randint(1, min(5, have))
            if used[dst] + q > caps[dst]:
                continue
            e = {"event_id": str(uuid.uuid4()), "event_type": "PRODUCT_MOVED",
                 "occurred_at": now, "product_id": p_, "from_zone_id": z, "to_zone_id": dst, "quantity": q}
            stock[(p_, z)] = have - q
            stock[(p_, dst)] = stock.get((p_, dst), 0) + q
            used[z] -= q
            used[dst] += q
        prod.send(e, p_, pace=1.0 / rate)
        sent += 1
    print(f"LOAD DONE: {sent} events", flush=True)


def run_evolution(sr):
    v2 = WmsProducer(make_serializer(sr, "schemas/warehouse_event_v2.avsc"))
    now = int(time.time() * 1000)
    v2.send({"event_id": str(uuid.uuid4()), "event_type": "PRODUCT_RECEIVED", "occurred_at": now,
             "product_id": "SKU-EVO", "zone_id": "ZONE-A", "quantity": 5,
             "warehouse_id": "wh-msk-1", "note": "schema v2 event"}, "SKU-EVO")
    v1 = WmsProducer(make_serializer(sr, "schemas/warehouse_event_v1.avsc"))
    v1.send({"event_id": str(uuid.uuid4()), "event_type": "PRODUCT_RECEIVED", "occurred_at": now + 1,
             "product_id": "SKU-EVO", "zone_id": "ZONE-A", "quantity": 1}, "SKU-EVO")
    print("EVOLUTION DONE: SKU-EVO avail=6. Проверьте версии схемы:", flush=True)
    print("  curl http://localhost:28081/subjects/warehouse-events-value/versions", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", choices=["demo", "replay", "load", "evolution"], default="demo")
    ap.add_argument("--rate", type=float, default=10.0)
    ap.add_argument("--duration", type=int, default=60)
    args = ap.parse_args()

    sr = SchemaRegistryClient({"url": SR_URL})
    for _ in range(60):
        try:
            sr.get_subjects()
            break
        except Exception:
            time.sleep(2)

    if args.scenario in ("demo", "replay"):
        run_demo(sr, replay=args.scenario == "replay")
    elif args.scenario == "load":
        run_load(sr, args.rate, args.duration)
    else:
        run_evolution(sr)


if __name__ == "__main__":
    main()
