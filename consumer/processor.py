import json
import uuid
from datetime import datetime, timezone

from cassandra import ConsistencyLevel
from cassandra.query import BatchStatement, BatchType


class ProcessingError(Exception):
    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


def _validation(msg):
    return ProcessingError("VALIDATION_ERROR", msg)


class EventProcessor:
    def __init__(self, session):
        self.s = session
        self.zones = {r.zone_id: r.capacity for r in session.execute("SELECT zone_id, capacity FROM zones")}
        p = session.prepare
        self.q_done = p("SELECT event_id FROM processed_events WHERE event_id=?")
        self.q_cell = p("SELECT available, reserved FROM inventory_by_product_zone WHERE product_id=? AND zone_id=?")
        self.q_wm = p("SELECT last_event_ts FROM cell_watermarks WHERE product_id=? AND zone_id=?")
        self.q_tot = p("SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id=?")
        self.q_order = p("SELECT order_id, status, items, created_at FROM orders WHERE order_id=?")
        self.q_zone_rows = p("SELECT available, reserved FROM inventory_by_zone WHERE zone_id=?")
        self.u_cell = p("UPDATE inventory_by_product_zone SET available=?, reserved=?, updated_at=?, last_event_id=? WHERE product_id=? AND zone_id=?")
        self.u_zone = p("UPDATE inventory_by_zone SET available=?, reserved=?, updated_at=? WHERE zone_id=? AND product_id=?")
        self.u_tot = p("UPDATE inventory_by_product SET total_available=?, total_reserved=?, updated_at=?, last_event_id=? WHERE product_id=?")
        self.u_wm = p("UPDATE cell_watermarks SET last_event_ts=?, last_event_id=? WHERE product_id=? AND zone_id=?")
        self.u_order = p("UPDATE orders SET status=?, items=?, created_at=?, updated_at=?, last_event_id=? WHERE order_id=?")
        self.i_hist = p("INSERT INTO event_history (entity_id, occurred_at, event_id, event_type, payload) VALUES (?,?,?,?,?)")
        self.i_done = p("INSERT INTO processed_events (event_id, event_type, occurred_at, processed_at, kafka_partition, kafka_offset) VALUES (?,?,?,?,?,?)")

    def _need(self, e, *fields):
        for f in fields:
            if e.get(f) in (None, ""):
                raise _validation(f"Missing required field '{f}' for {e.get('event_type')}")

    def _qty(self, e):
        q = e.get("quantity")
        if not isinstance(q, int) or isinstance(q, bool) or q <= 0:
            raise _validation(f"Invalid quantity: {q} (must be positive int)")
        return q

    def _zone_cap(self, z):
        if z not in self.zones:
            raise ProcessingError("UNKNOWN_ZONE", f"Unknown zone {z}")
        return self.zones[z]

    def _zone_used(self, z):
        return sum(r.available + r.reserved for r in self.s.execute(self.q_zone_rows, (z,)))

    def _load(self, p_, z):
        r = self.s.execute(self.q_cell, (p_, z)).one()
        return (r.available, r.reserved) if r else (0, 0)

    def handle(self, event, meta):
        try:
            eid = uuid.UUID(event["event_id"])
        except Exception:
            raise _validation(f"Invalid event_id: {event.get('event_id')!r}")
        ts = event.get("occurred_at")
        if not isinstance(ts, int) or ts <= 0:
            raise _validation("occurred_at must be positive epoch millis")

        if self.s.execute(self.q_done, (eid,)).one():
            return "duplicate"

        etype = event.get("event_type")
        handler = self._HANDLERS.get(etype)
        if handler is None:
            raise ProcessingError("UNKNOWN_EVENT_TYPE", f"Unknown event_type {etype!r}")

        updates, order_upd, entity = handler(self, event)

        for (p_, z) in updates:
            row = self.s.execute(self.q_wm, (p_, z)).one()
            if row and ts < row.last_event_ts:
                return "stale"

        self._write(event, meta, eid, ts, updates, order_upd, entity)
        return "applied"

    def _h_received(self, e):
        self._need(e, "product_id", "zone_id")
        q = self._qty(e)
        p_, z = e["product_id"], e["zone_id"]
        cap = self._zone_cap(z)
        if self._zone_used(z) + q > cap:
            raise ProcessingError("CAPACITY_EXCEEDED", f"Zone {z} capacity {cap} exceeded")
        a, r = self._load(p_, z)
        return {(p_, z): (a + q, r, a, r)}, None, p_

    def _h_shipped(self, e):
        self._need(e, "product_id", "zone_id")
        q = self._qty(e)
        p_, z = e["product_id"], e["zone_id"]
        self._zone_cap(z)
        a, r = self._load(p_, z)
        if a < q:
            raise ProcessingError("INSUFFICIENT_STOCK", f"{p_}@{z}: available {a} < shipped {q}")
        return {(p_, z): (a - q, r, a, r)}, None, p_

    def _h_moved(self, e):
        self._need(e, "product_id", "from_zone_id", "to_zone_id")
        q = self._qty(e)
        p_, src, dst = e["product_id"], e["from_zone_id"], e["to_zone_id"]
        if src == dst:
            raise _validation("from_zone_id == to_zone_id")
        self._zone_cap(src)
        cap_dst = self._zone_cap(dst)
        if self._zone_used(dst) + q > cap_dst:
            raise ProcessingError("CAPACITY_EXCEEDED", f"Zone {dst} capacity {cap_dst} exceeded")
        a1, r1 = self._load(p_, src)
        if a1 < q:
            raise ProcessingError("INSUFFICIENT_STOCK", f"{p_}@{src}: available {a1} < moved {q}")
        a2, r2 = self._load(p_, dst)
        return {(p_, src): (a1 - q, r1, a1, r1), (p_, dst): (a2 + q, r2, a2, r2)}, None, p_

    def _h_reserved(self, e):
        self._need(e, "product_id", "zone_id")
        q = self._qty(e)
        p_, z = e["product_id"], e["zone_id"]
        self._zone_cap(z)
        a, r = self._load(p_, z)
        if a < q:
            raise ProcessingError("INSUFFICIENT_STOCK", f"{p_}@{z}: available {a} < reserved {q}")
        return {(p_, z): (a - q, r + q, a, r)}, None, p_

    def _h_released(self, e):
        self._need(e, "product_id", "zone_id")
        q = self._qty(e)
        p_, z = e["product_id"], e["zone_id"]
        self._zone_cap(z)
        a, r = self._load(p_, z)
        if r < q:
            raise ProcessingError("INSUFFICIENT_RESERVE", f"{p_}@{z}: reserved {r} < released {q}")
        return {(p_, z): (a + q, r - q, a, r)}, None, p_

    def _h_counted(self, e):
        self._need(e, "product_id", "zone_id")
        cq = e.get("counted_quantity")
        if not isinstance(cq, int) or isinstance(cq, bool) or cq < 0:
            raise _validation(f"Invalid counted_quantity: {cq} (must be >= 0)")
        p_, z = e["product_id"], e["zone_id"]
        cap = self._zone_cap(z)
        a, r = self._load(p_, z)
        if self._zone_used(z) - a + cq > cap:
            raise ProcessingError("CAPACITY_EXCEEDED", f"Zone {z} capacity {cap} exceeded")
        return {(p_, z): (cq, r, a, r)}, None, p_

    def _order_cells(self, items, reserve):
        old, cur = {}, {}
        for it in items:
            p_, z, q = it.get("product_id"), it.get("zone_id"), it.get("quantity")
            if not p_ or not z or not isinstance(q, int) or q <= 0:
                raise _validation(f"Invalid order item: {it}")
            self._zone_cap(z)
            if (p_, z) not in old:
                old[(p_, z)] = self._load(p_, z)
                cur[(p_, z)] = old[(p_, z)]
            a, r = cur[(p_, z)]
            if reserve:
                if a < q:
                    raise ProcessingError("INSUFFICIENT_STOCK", f"{p_}@{z}: available {a} < order qty {q}")
                cur[(p_, z)] = (a - q, r + q)
            else:
                if r < q:
                    raise ProcessingError("INSUFFICIENT_RESERVE", f"{p_}@{z}: reserved {r} < order qty {q}")
                cur[(p_, z)] = (a, r - q)
        return {k: (*cur[k], *old[k]) for k in old}

    def _h_order_created(self, e):
        self._need(e, "order_id", "items")
        oid, items = e["order_id"], e["items"]
        if not isinstance(items, list) or not items:
            raise _validation("items must be a non-empty list")
        if self.s.execute(self.q_order, (oid,)).one():
            raise ProcessingError("ORDER_ALREADY_EXISTS", f"Order {oid} already exists")
        updates = self._order_cells(items, reserve=True)
        order = {"order_id": oid, "status": "CREATED", "items": json.dumps(items),
                 "created_at": datetime.fromtimestamp(e["occurred_at"] / 1000, tz=timezone.utc)}
        return updates, order, oid

    def _h_order_completed(self, e):
        self._need(e, "order_id")
        oid = e["order_id"]
        row = self.s.execute(self.q_order, (oid,)).one()
        if not row:
            raise ProcessingError("ORDER_NOT_FOUND", f"Order {oid} not found")
        if row.status != "CREATED":
            raise ProcessingError("INVALID_ORDER_STATE", f"Order {oid} is {row.status}, expected CREATED")
        updates = self._order_cells(json.loads(row.items), reserve=False)
        order = {"order_id": oid, "status": "COMPLETED", "items": row.items, "created_at": row.created_at}
        return updates, order, oid

    _HANDLERS = {
        "PRODUCT_RECEIVED": _h_received,
        "PRODUCT_SHIPPED": _h_shipped,
        "PRODUCT_MOVED": _h_moved,
        "PRODUCT_RESERVED": _h_reserved,
        "PRODUCT_RELEASED": _h_released,
        "INVENTORY_COUNTED": _h_counted,
        "ORDER_CREATED": _h_order_created,
        "ORDER_COMPLETED": _h_order_completed,
    }

    def _write(self, e, meta, eid, ts, updates, order_upd, entity):
        now = datetime.now(timezone.utc)
        occ = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
        batch = BatchStatement(batch_type=BatchType.LOGGED,
                               consistency_level=ConsistencyLevel.LOCAL_QUORUM)
        prod_delta = {}
        for (p_, z), (na, nr, oa, orr) in updates.items():
            batch.add(self.u_cell, (na, nr, now, eid, p_, z))
            batch.add(self.u_zone, (na, nr, now, z, p_))
            batch.add(self.u_wm, (ts, eid, p_, z))
            da, dr = prod_delta.get(p_, (0, 0))
            prod_delta[p_] = (da + na - oa, dr + nr - orr)
        for p_, (da, dr) in prod_delta.items():
            row = self.s.execute(self.q_tot, (p_,)).one()
            ta, tr = (row.total_available, row.total_reserved) if row else (0, 0)
            batch.add(self.u_tot, (ta + da, tr + dr, now, eid, p_))
        if order_upd:
            batch.add(self.u_order, (order_upd["status"], order_upd["items"],
                                     order_upd["created_at"], now, eid, order_upd["order_id"]))
        batch.add(self.i_hist, (entity, occ, eid, e["event_type"], json.dumps(e, ensure_ascii=False)))
        batch.add(self.i_done, (eid, e["event_type"], occ, now, meta["partition"], meta["offset"]))
        self.s.execute(batch)
