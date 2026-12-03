import base64
import json
import logging
import os
import signal
import threading
import time
import uuid
from datetime import datetime, timezone

import uvicorn
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from processor import EventProcessor, ProcessingError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("consumer")

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
SR_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = os.getenv("TOPIC", "warehouse-events")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "warehouse-events-dlq")
GROUP = os.getenv("GROUP_ID", "warehouse-state-consumer")
CONTACTS = os.getenv("CASSANDRA_CONTACT_POINTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "warehouse")
PORT = int(os.getenv("METRICS_PORT", "8000"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))

EVENTS = Counter("warehouse_events_processed_total", "Events processed", ["event_type", "status"])
DLQ_TOTAL = Counter("warehouse_dlq_total", "Events sent to DLQ", ["error_code"])
ERRS = Counter("warehouse_processing_errors_total", "Transient processing errors")
LAT = Histogram("warehouse_event_processing_seconds", "Event processing latency")
LAG = Gauge("warehouse_consumer_lag", "Consumer lag (sum over partitions)")

session = None
processor = None
deserializer = None
dlq = None
READY = False
RUNNING = True


class DlqSender:
    def __init__(self):
        self.p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})

    def send(self, msg, event, code, reason, attempts=1):
        original = event if event is not None else {
            "raw_base64": base64.b64encode(msg.value() or b"").decode()
        }
        payload = {
            "original_event": original,
            "error_reason": reason,
            "error_code": code,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {
                "topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                "key": msg.key().decode() if msg.key() else None,
            },
            "consumer_group": GROUP,
            "attempts": attempts,
        }
        self.p.produce(DLQ_TOPIC, key=msg.key(),
                       value=json.dumps(payload, ensure_ascii=False, default=str).encode())
        if self.p.flush(15) > 0:
            raise RuntimeError("DLQ produce failed (not flushed)")
        log.warning("DLQ: code=%s partition=%s offset=%s reason=%s",
                    code, msg.partition(), msg.offset(), reason)


def connect_cassandra():
    profile = ExecutionProfile(consistency_level=ConsistencyLevel.LOCAL_QUORUM, request_timeout=20)
    for _ in range(60):
        try:
            cluster = Cluster(CONTACTS, port=9042)
            s = cluster.connect(KEYSPACE)
            log.info("Connected to Cassandra (keyspace=%s, LOCAL_QUORUM)", KEYSPACE)
            return cluster, s
        except Exception as e:
            log.warning("Cassandra not ready: %s — retry in 3s", e)
            time.sleep(3)
    raise RuntimeError("Cassandra unavailable")


def stats_cb(stats_json):
    stats = json.loads(stats_json)
    lag = 0
    for t in stats.get("topics", {}).values():
        for part in t.get("partitions", {}).values():
            if part.get("consumer_lag", -1) >= 0:
                lag += part["consumer_lag"]
    LAG.set(lag)


def process_message(msg):
    meta = {"partition": msg.partition(), "offset": msg.offset()}
    try:
        event = deserializer(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        if event is None:
            raise SerializationError("empty message (tombstone)")
    except SerializationError as ex:
        dlq.send(msg, None, "DESERIALIZATION_ERROR", str(ex))
        DLQ_TOTAL.labels("DESERIALIZATION_ERROR").inc()
        return "unknown", "dlq", None

    etype = event.get("event_type", "unknown")
    eid = event.get("event_id")
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return etype, processor.handle(event, meta), eid
        except ProcessingError as ex:
            dlq.send(msg, event, ex.code, str(ex), attempt)
            DLQ_TOTAL.labels(ex.code).inc()
            return etype, "dlq", eid
        except Exception as ex:
            ERRS.inc()
            log.warning("transient error (attempt %d/%d): %s", attempt, MAX_RETRIES, ex)
            if attempt == MAX_RETRIES:
                dlq.send(msg, event, "PROCESSING_ERROR", f"{type(ex).__name__}: {ex}", attempt)
                DLQ_TOTAL.labels("PROCESSING_ERROR").inc()
                return etype, "dlq", eid
            time.sleep(min(0.5 * 2 ** attempt, 8))


app = FastAPI(title="Warehouse State API")


@app.get("/healthz")
def healthz():
    if not READY:
        raise HTTPException(503, "not ready")
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def _row(r):
    return dict(r._asdict()) if r else None


@app.get("/inventory/{product_id}")
def inventory_product(product_id: str):
    zones = [_row(r) for r in session.execute(
        "SELECT * FROM inventory_by_product_zone WHERE product_id=%s", (product_id,))]
    total = _row(session.execute(
        "SELECT * FROM inventory_by_product WHERE product_id=%s", (product_id,)).one())
    return {"product_id": product_id, "total": total, "by_zone": zones}


@app.get("/inventory/{product_id}/{zone_id}")
def inventory_cell(product_id: str, zone_id: str):
    r = _row(session.execute(
        "SELECT * FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s",
        (product_id, zone_id)).one())
    return r or {"product_id": product_id, "zone_id": zone_id, "available": 0, "reserved": 0}


@app.get("/zones/{zone_id}/inventory")
def inventory_zone(zone_id: str):
    return [_row(r) for r in session.execute(
        "SELECT * FROM inventory_by_zone WHERE zone_id=%s", (zone_id,))]


@app.get("/orders/{order_id}")
def get_order(order_id: str):
    r = _row(session.execute("SELECT * FROM orders WHERE order_id=%s", (order_id,)).one())
    if not r:
        raise HTTPException(404, "order not found")
    r["items"] = json.loads(r["items"])
    return r


@app.get("/events/{event_id}")
def get_event(event_id: str):
    r = _row(session.execute("SELECT * FROM processed_events WHERE event_id=%s",
                             (uuid.UUID(event_id),)).one())
    return {"processed": r is not None, "event": r}


@app.get("/history/{entity_id}")
def history(entity_id: str):
    return [_row(r) for r in session.execute(
        "SELECT * FROM event_history WHERE entity_id=%s LIMIT 100", (entity_id,))]


def main():
    global session, processor, deserializer, dlq, READY, RUNNING

    cluster, session = connect_cassandra()
    processor = EventProcessor(session)

    sr = SchemaRegistryClient({"url": SR_URL})
    for _ in range(60):
        try:
            sr.get_subjects()
            break
        except Exception:
            time.sleep(2)
    deserializer = AvroDeserializer(schema_registry_client=sr)
    dlq = DlqSender()

    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()

    def on_revoke(c, parts):
        log.info("Partitions revoked: %s", parts)
        try:
            c.commit(asynchronous=False)
        except Exception:
            pass

    consumer = Consumer({
        "bootstrap.servers": KAFKA,
        "group.id": GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "statistics.interval.ms": 5000,
        "stats_cb": stats_cb,
    })
    consumer.subscribe([TOPIC], on_revoke=on_revoke)
    READY = True
    log.info("Subscribed to %s as group %s", TOPIC, GROUP)

    def stop(signum, frame):
        global RUNNING
        log.info("Shutdown signal received")
        RUNNING = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        while RUNNING:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka error: %s", msg.error())
                continue
            start = time.perf_counter()
            try:
                etype, outcome, eid = process_message(msg)
            except Exception:
                log.exception("Unexpected failure, will reprocess offset %s", msg.offset())
                consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                time.sleep(2)
                continue
            LAT.observe(time.perf_counter() - start)
            EVENTS.labels(etype, outcome).inc()
            consumer.commit(message=msg, asynchronous=False)
            log.info("event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
                     eid, etype, msg.partition(), msg.offset(), outcome)
    finally:
        consumer.close()
        cluster.shutdown()
        log.info("Consumer stopped")


if __name__ == "__main__":
    main()
