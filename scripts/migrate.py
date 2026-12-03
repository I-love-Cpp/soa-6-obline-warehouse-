import glob
import os
import time

from cassandra.cluster import Cluster

CONTACTS = os.getenv("CASSANDRA_CONTACT_POINTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "warehouse")


def wait_cluster():
    for _ in range(100):
        try:
            cluster = Cluster(CONTACTS, port=9042)
            session = cluster.connect()
            peers = list(session.execute("SELECT peer FROM system.peers"))
            if len(peers) >= 2:
                print(f"Cassandra cluster ready: {len(peers) + 1} nodes", flush=True)
                return session
            session.shutdown()
        except Exception as e:
            print(f"waiting for cassandra: {e}", flush=True)
        time.sleep(3)
    raise SystemExit("Cassandra cluster not ready")


def statements(sql: str):
    lines = [l for l in sql.splitlines() if not l.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


session = wait_cluster()
session.execute(
    f"CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} "
    "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"
)
session.set_keyspace(KEYSPACE)
session.execute(
    "CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamp)"
)
applied = {r.name for r in session.execute("SELECT name FROM schema_migrations")}

for path in sorted(glob.glob("migrations/*.cql")):
    name = os.path.basename(path)
    if name in applied:
        print(f"skip {name}", flush=True)
        continue
    with open(path, encoding="utf-8") as f:
        for stmt in statements(f.read()):
            session.execute(stmt)
    session.execute(
        "INSERT INTO schema_migrations (name, applied_at) VALUES (%s, toTimestamp(now()))",
        (name,),
    )
    print(f"applied {name}", flush=True)

print("Migrations done", flush=True)
