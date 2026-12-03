import json
import sys
import urllib.request
import uuid

BASE = "http://localhost:28000"
NS = uuid.NAMESPACE_URL
ok = True


def get(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as r:
        return json.load(r)


def raw(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as r:
        return r.read().decode()


def check(name, cond):
    global ok
    ok = ok and bool(cond)
    print(("OK   " if cond else "FAIL ") + name)


EXPECTED = {
    "SKU-001": {"total": (150, 6), "zones": {"ZONE-A": (70, 6), "ZONE-B": (50, 0), "ZONE-C": (30, 0)}},
    "SKU-002": {"total": (70, 0), "zones": {"ZONE-A": (30, 0), "ZONE-B": (25, 0), "ZONE-C": (15, 0)}},
    "SKU-003": {"total": (80, 0), "zones": {"ZONE-C": (80, 0)}},
}
ZONE_TOTALS = {"ZONE-A": (100, 6), "ZONE-B": (75, 0), "ZONE-C": (125, 0)}

for p, exp in EXPECTED.items():
    for z, (a, r) in exp["zones"].items():
        cell = get(f"/inventory/{p}/{z}")
        check(f"{p}@{z} avail={a} res={r}", (cell["available"], cell["reserved"]) == (a, r))
    tot = get(f"/inventory/{p}")["total"]
    check(f"{p} total={exp['total']}", (tot["total_available"], tot["total_reserved"]) == exp["total"])

for z, (a, r) in ZONE_TOTALS.items():
    rows = get(f"/zones/{z}/inventory")
    check(f"zone {z} sum=({a},{r})",
          (sum(x["available"] for x in rows), sum(x["reserved"] for x in rows)) == (a, r))

check("ORD-200 COMPLETED", get("/orders/ORD-200")["status"] == "COMPLETED")

e01 = str(uuid.uuid5(NS, "smart-warehouse/demo/e01"))
check("e01 в processed_events", get(f"/events/{e01}")["processed"])

m = raw("/metrics")


def msum(name, sub=""):
    return sum(float(l.rsplit(" ", 1)[1]) for l in m.splitlines()
               if l.startswith(name + "{") and sub in l)


check("duplicate >= 1 (идемпотентность)", msum("warehouse_events_processed_total", 'status="duplicate"') >= 1)
check("stale >= 1 (out-of-order)", msum("warehouse_events_processed_total", 'status="stale"') >= 1)
check("DLQ >= 3", msum("warehouse_dlq_total") >= 3)

print("\nRESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
