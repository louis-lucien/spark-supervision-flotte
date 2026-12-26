"""Contrôle d'intégrité de bout en bout (à lancer après une panne : voir failover.sh).

1. bronze : chaque message Kafka (topic, partition, offset) présent au plus une fois ;
2. silver : aucun msg_id en double ;
3. gold : PostgreSQL ⊆ Delta gold, et Kafka « alertes-flotte » = PostgreSQL, sans doublon ;
4. les 9 requêtes Spark avancent (micro-batchs récents dans la table de progression).
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time

import psycopg
from aiokafka import AIOKafkaConsumer
from deltalake import DeltaTable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@postgres:5432/flotte")
LAKE = os.getenv("LAKE", "/data/lake")
QUERIES = ["bronze", "silver_positions", "silver_livraisons", "gold_fenetres", "gold_arret", "gold_corridor",
           "gold_livraison", "gold_positions", "gold_kpi"]
results = []


def check(ok, label):
    results.append(ok)
    print(f"  {'OK  ' if ok else 'ÉCHEC'} {label}", flush=True)


async def kafka_alerts() -> list[str]:
    c = AIOKafkaConsumer("alertes-flotte", bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest",
                         enable_auto_commit=False, group_id=None)
    await c.start()
    ids = []
    try:
        idle = 0
        while idle < 3:
            batch = await c.getmany(timeout_ms=1000)
            idle = 0 if batch else idle + 1
            ids += [json.loads(m.value)["alert_id"] for msgs in batch.values() for m in msgs]
    finally:
        await c.stop()
    return ids


async def main():
    conn = psycopg.connect(PG_DSN, autocommit=True)
    bronze = DeltaTable(f"{LAKE}/bronze/flux").to_pyarrow_table(columns=["topic", "partition", "offset"]).to_pandas()
    dup_b = bronze.duplicated(["topic", "partition", "offset"]).sum()
    check(dup_b == 0, f"bronze : {len(bronze):,} messages Kafka, {dup_b} en double".replace(",", " "))

    silver = DeltaTable(f"{LAKE}/silver/positions").to_pyarrow_table(columns=["msg_id"]).to_pandas()
    dup_s = silver["msg_id"].duplicated().sum()
    check(dup_s == 0, f"silver : {len(silver):,} positions, {dup_s} msg_id en double".replace(",", " "))

    # On fige l'outbox : seules les alertes déjà publiées sont comparées au topic Kafka.
    pg = {r[0] for r in conn.execute("SELECT alert_id FROM alertes WHERE publie").fetchall()}
    gold = set(DeltaTable(f"{LAKE}/gold/alertes").to_pyarrow_table(columns=["alert_id"]).to_pandas()["alert_id"])
    check(pg <= gold, f"PostgreSQL ⊆ Delta gold ({len(pg)} alertes publiées, {len(gold)} dans gold)")
    ids = await kafka_alerts()
    dup_k = len(ids) - len(set(ids))
    check(dup_k == 0, f"Kafka « alertes-flotte » : {len(ids)} messages, {dup_k} en double")
    check(pg <= set(ids), f"chaque alerte publiée en base est dans Kafka ({len(pg & set(ids))} / {len(pg)})")

    rows = dict(conn.execute(
        "SELECT requete, max(heure) FROM progression GROUP BY requete").fetchall())
    now = time.time()
    stale = [q for q in QUERIES if q not in rows or now - rows[q].timestamp() > 60]
    check(not stale, f"les 9 requêtes Spark avancent {('(en retard : ' + ', '.join(stale) + ')') if stale else ''}")

    print(f"\n{sum(results)}/{len(results)} contrôles réussis : {'SUCCÈS' if all(results) else 'ÉCHEC'}")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    asyncio.run(main())
