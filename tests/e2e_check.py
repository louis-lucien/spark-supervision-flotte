"""Test de bout en bout : des camions de test (identifiants uniques) rejouent chaque situation,
puis on vérifie ce que le pipeline Spark en a fait, couche par couche.

    docker compose --profile test run --rm tests python e2e_check.py

Dure environ 4 minutes : l'arrêt prolongé doit réellement durer plus de 2 minutes, car les messages
plus vieux que le watermark sont écartés par Spark (on ne peut pas « tricher » en les antidatant).
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import sys
import time
import uuid

import psycopg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from deltalake import DeltaTable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@postgres:5432/flotte")
LAKE = os.getenv("LAKE", "/data/lake")
RUN = uuid.uuid4().hex[:6].upper()
ROUTE = "N1-EST"
MBR, FTK, TMB = (14.4200, -16.9600), (14.3390, -16.4110), (13.7707, -13.6673)

results: list[tuple[bool, str]] = []


def check(ok: bool, label: str) -> None:
    results.append((ok, label))
    print(f"  {'OK  ' if ok else 'ÉCHEC'} {label}", flush=True)


def on_route(f: float, north_km: float = 0.0) -> tuple[float, float]:
    """Point à la fraction f du tronçon Mbour → Fatick (loin des deux villes), décalé vers le nord si besoin."""
    return MBR[0] + (FTK[0] - MBR[0]) * f + north_km / 111.0, MBR[1] + (FTK[1] - MBR[1]) * f


class Sender:
    def __init__(self, producer: AIOKafkaProducer) -> None:
        self.p = producer
        self.msg_ids: dict[str, list[str]] = {}

    async def ping(self, truck: str, lat: float, lon: float, speed: float, fuel: float = 60.0,
                   temp: float = 88.0, event_ms: int | None = None, msg_id: str | None = None, **override) -> str:
        msg = {"msg_id": msg_id or str(uuid.uuid4()), "camion_id": f"TST{RUN}-{truck}", "chauffeur": "Test",
               "mission_id": f"M-TST{RUN}-{truck}", "route_id": ROUTE, "event_ms": event_ms or int(time.time() * 1000),
               "lat": round(lat, 5), "lon": round(lon, 5), "vitesse_kmh": speed, "carburant_pct": fuel,
               "temp_moteur_c": temp}
        msg.update(override)
        await self.p.send_and_wait("positions", json.dumps(msg).encode(), key=msg["camion_id"].encode())
        self.msg_ids.setdefault(truck, []).append(msg["msg_id"])
        return msg["msg_id"]

    async def delivery(self, truck: str, destination: str) -> None:
        msg = {"msg_id": str(uuid.uuid4()), "mission_id": f"M-TST{RUN}-{truck}", "camion_id": f"TST{RUN}-{truck}",
               "destination": destination, "event_ms": int(time.time() * 1000), "statut": "LIVRE"}
        await self.p.send_and_wait("livraisons", json.dumps(msg).encode(), key=msg["camion_id"].encode())


async def every_2s(n: int, fn) -> None:
    for i in range(n):
        await fn(i)
        await asyncio.sleep(2)


async def scenarios(s: Sender) -> None:
    async def vitesse(i): await s.ping("vitesse", *on_route(0.30 + i * 0.002), 110)
    async def chaud(i): await s.ping("chaud", *on_route(0.40 + i * 0.002), 70, temp=112)
    async def arret(i): await s.ping("arret", *on_route(0.50), 0, fuel=55)
    async def siphon(i): await s.ping("siphon", *on_route(0.60), 0, fuel=60 - max(0, min(20, (i - 10) * 20 / 15)))
    async def corridor(i): await s.ping("corridor", *on_route(0.45 + i * 0.002, north_km=15), 65)
    async def suspecte(i):
        await s.ping("suspecte", *on_route(0.70 + i * 0.002), 65)
        if i == 10:
            await s.delivery("suspecte", "TMB")      # confirmée à Tambacounda… à plus de 250 km de là
    async def livree(i):
        await s.ping("livree", *TMB, 0)
        if i == 10:
            await s.delivery("livree", "TMB")        # vraie livraison : le camion est bien à Tambacounda
    async def normal(i):
        mid = await s.ping("normal", *on_route(0.20 + i * 0.002), 70)
        if i == 3:
            await s.ping("normal", *on_route(0.20 + i * 0.002), 70, msg_id=mid)   # doublon exact
    await asyncio.gather(every_2s(40, vitesse), every_2s(10, chaud), every_2s(70, arret), every_2s(40, siphon),
                         every_2s(10, corridor), every_2s(20, suspecte), every_2s(20, livree), every_2s(15, normal))
    # défauts : message invalide (vitesse négative), GPS hors zone, message très en retard (3 min)
    await s.ping("invalide", *on_route(0.25), -5)
    await s.ping("horszone", 0.0, 0.0, 60)
    s.late_id = await s.ping("retard", *on_route(0.26), 60, event_ms=int(time.time() * 1000) - 180_000)


EXPECTED = {"vitesse": "EXCES_VITESSE", "chaud": "SURCHAUFFE", "arret": "ARRET_PROLONGE", "siphon": "SIPHONNAGE",
            "corridor": "SORTIE_CORRIDOR", "suspecte": "LIVRAISON_SUSPECTE"}


def pg_alerts(conn) -> list[tuple[str, str, str]]:
    return conn.execute("SELECT alert_id, regle, camion_id FROM alertes WHERE camion_id LIKE %s",
                        (f"TST{RUN}-%",)).fetchall()


async def main() -> None:
    print(f"Lot de test {RUN} : 8 camions de test, environ 4 minutes", flush=True)
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
    await producer.start()
    s = Sender(producer)
    t0 = time.time()
    try:
        await scenarios(s)
    finally:
        await producer.stop()
    print(f"Messages envoyés en {time.time() - t0:.0f} s ; attente des résultats (au plus 90 s)…", flush=True)

    conn = psycopg.connect(PG_DSN, autocommit=True)
    deadline = time.time() + 90
    rejets_attendus = s.msg_ids["invalide"] + s.msg_ids["horszone"]
    while time.time() < deadline:
        found = {(r, c.split("-", 1)[1]) for _, r, c in pg_alerts(conn)}
        # on attend aussi les rejets : les messages invalides sont envoyés en fin de scénario
        n_rejets = conn.execute("SELECT count(*) FROM rejets WHERE msg_id = ANY(%s)", (rejets_attendus,)).fetchone()[0]
        if all((rule, truck) in found for truck, rule in EXPECTED.items()) and n_rejets == len(rejets_attendus):
            break
        await asyncio.sleep(3)
    await asyncio.sleep(10)                      # laisse passer d'éventuelles alertes en trop

    print("\nCouche gold (alertes) :")
    rows = pg_alerts(conn)
    found = {(r, c.split("-", 1)[1]) for _, r, c in rows}
    for truck, rule in EXPECTED.items():
        check((rule, truck) in found, f"alerte attendue : {rule}")
    extra = [(r, c) for r, c in found if EXPECTED.get(c) != r]
    check(not extra, f"aucune alerte en trop sur les camions de test {('(' + str(extra) + ')') if extra else ''}")
    check(len(rows) == len(EXPECTED), f"une seule alerte par situation ({len(rows)} / {len(EXPECTED)})")

    print("\nCouche silver (Delta) :")
    silver = DeltaTable(f"{LAKE}/silver/positions").to_pyarrow_table(
        columns=["msg_id", "camion_id"]).to_pandas()
    mine = silver[silver["camion_id"].str.startswith(f"TST{RUN}-")]
    dup = s.msg_ids["normal"][3]
    check((mine["msg_id"] == dup).sum() == 1, "doublon absorbé : 1 seule copie dans silver")
    check(not mine["msg_id"].duplicated().any(), "aucun msg_id en double dans silver")
    check((mine["msg_id"] == s.late_id).sum() == 0, "message de 3 min de retard écarté par le watermark")
    check(not mine["camion_id"].str.endswith(("-invalide", "-horszone")).any(), "messages invalides absents de silver")

    rej = dict(conn.execute("SELECT msg_id, motif FROM rejets WHERE msg_id = ANY(%s)",
                            (s.msg_ids["invalide"] + s.msg_ids["horszone"],)).fetchall())
    check(rej.get(s.msg_ids["invalide"][0]) == "VITESSE_INVALIDE", "vitesse négative rejetée (VITESSE_INVALIDE)")
    check(rej.get(s.msg_ids["horszone"][0]) == "HORS_ZONE", "GPS hors du Sénégal rejeté (HORS_ZONE)")

    bronze = DeltaTable(f"{LAKE}/bronze/flux").to_pyarrow_table(columns=["raw"]).to_pandas()
    check(bronze["raw"].str.contains(s.late_id, regex=False).any(), "le message en retard est bien conservé en bronze")

    print("\nCouche de service et Kafka :")
    pos = conn.execute("SELECT vitesse_kmh FROM positions WHERE camion_id = %s", (f"TST{RUN}-normal",)).fetchone()
    check(pos is not None, "dernière position du camion publiée pour la carte")

    consumer = AIOKafkaConsumer("alertes-flotte", bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest",
                                enable_auto_commit=False, group_id=None)
    await consumer.start()
    seen: list[str] = []
    try:
        end = time.time() + 15
        while time.time() < end:
            batch = await consumer.getmany(timeout_ms=1000)
            for msgs in batch.values():
                for m in msgs:
                    a = json.loads(m.value)
                    if a["camion_id"].startswith(f"TST{RUN}-"):
                        seen.append(a["alert_id"])
            if len(seen) >= len(rows) and not batch:
                break
    finally:
        await consumer.stop()
    check(sorted(seen) == sorted(r[0] for r in rows),
          f"topic « alertes-flotte » : chaque alerte publiée une fois ({len(seen)} / {len(rows)})")

    lat = conn.execute(
        "SELECT regle, round(extract(epoch FROM detectee_le - heure_evenement)::numeric, 1) FROM alertes "
        "WHERE camion_id LIKE %s ORDER BY regle", (f"TST{RUN}-%",)).fetchall()
    print("\nDélai de détection (heure de l'événement → alerte en base) :")
    for regle, sec in lat:
        print(f"  {regle:20} {sec} s")

    passed = sum(ok for ok, _ in results)
    print(f"\n{passed}/{len(results)} contrôles réussis : {'SUCCÈS' if passed == len(results) else 'ÉCHEC'}")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    asyncio.run(main())
