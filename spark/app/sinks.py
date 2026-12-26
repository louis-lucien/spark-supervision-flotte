"""Écritures vers PostgreSQL (couche de service du tableau de bord) et publication des alertes.

Garanties :
- Delta : écriture idempotente dans foreachBatch grâce à (txnAppId, txnVersion = batch_id) ;
  si Spark rejoue un micro-batch après une panne, Delta reconnaît la version et ne réécrit pas.
  Les alertes gold utilisent un MERGE sur alert_id, idempotent par nature.
- PostgreSQL : upsert sur une clé déterministe (alert_id, camion_id, …) : rejouer ne crée pas de doublon.
- Kafka « alertes-flotte » : le sink Kafka de Spark n'est qu'« au moins une fois ». On utilise donc le
  motif *outbox* : l'alerte est d'abord enregistrée en base (publie = false), puis publiée, puis marquée.
  Une alerte n'est publiée qu'une fois en fonctionnement normal ; après un arrêt brutal entre la
  publication et le marquage, elle peut l'être deux fois, avec la même clé (alert_id) : le
  consommateur la dédoublonne.
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import timezone

import psycopg
from confluent_kafka import Producer

from .config import KAFKA, PG_DSN, TOPIC_ALERTES

log = logging.getLogger(__name__)
_local = threading.local()
_producer: Producer | None = None
_producer_lock = threading.Lock()
# Les 4 requêtes d'alertes écrivent dans la même table Delta gold : on sérialise leurs MERGE pour éviter
# les conflits de transactions concurrentes (elles tournent toutes dans ce même processus pilote).
_gold_lock = threading.Lock()


def pg() -> psycopg.Connection:
    """Une connexion par thread : chaque requête Spark exécute son foreachBatch dans son propre thread."""
    conn = getattr(_local, "conn", None)
    if conn is None or conn.closed:
        conn = psycopg.connect(PG_DSN, autocommit=False)
        _local.conn = conn
    return conn


def producer() -> Producer:
    global _producer
    with _producer_lock:
        if _producer is None:
            _producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "acks": "all"})
        return _producer


def delta_append(df, table_path: str, app_id: str, batch_id: int) -> None:
    (df.write.format("delta").mode("append")
       .option("txnAppId", app_id).option("txnVersion", batch_id)
       .save(table_path))


def _utc(ts):
    return ts.replace(tzinfo=timezone.utc) if ts is not None and ts.tzinfo is None else ts


ALERT_COLUMNS = ["alert_id", "regle", "gravite", "camion_id", "mission_id", "route_id",
                 "heure_evenement", "details", "lat", "lon"]

INSERT_ALERT = """
INSERT INTO alertes (alert_id, regle, gravite, camion_id, mission_id, route_id, heure_evenement, details, lat, lon)
SELECT %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
WHERE NOT EXISTS (                     -- même épisode : une seule alerte par règle et par camion sur 3 min
    SELECT 1 FROM alertes a
    WHERE a.regle = %s AND a.camion_id = %s AND a.alert_id <> %s
      AND a.heure_evenement BETWEEN %s - interval '3 minutes' AND %s + interval '3 minutes')
ON CONFLICT (alert_id) DO NOTHING
"""


def ecrire_alertes(df, batch_id: int, app_id: str, lake_path: str) -> None:
    """foreachBatch commun à toutes les règles : Delta gold + PostgreSQL + publication Kafka (outbox)."""
    rows = df.select(*ALERT_COLUMNS).dropDuplicates(["alert_id"]).collect()
    if not rows:
        return
    # Le MERGE part des lignes déjà collectées (quelques alertes) : sans cela, Spark recalculerait tout
    # le micro-batch (agrégations, état, UDF) une seconde fois pour alimenter le MERGE.
    src = df.sparkSession.createDataFrame(rows, df.select(*ALERT_COLUMNS).schema)
    # MERGE plutôt qu'un simple ajout : en mode « update », une même alerte peut revenir dans plusieurs
    # micro-batchs ; le MERGE sur alert_id la garde une seule fois et rend le rejeu sans effet.
    view = f"src_{app_id.replace('-', '_')}"
    src.createOrReplaceTempView(view)
    with _gold_lock:
        src.sparkSession.sql(
            f"MERGE INTO delta.`{lake_path}` t USING {view} s ON t.alert_id = s.alert_id WHEN NOT MATCHED THEN INSERT *")
    conn = pg()
    with conn.cursor() as cur:
        for r in rows:
            ts = _utc(r.heure_evenement)
            cur.execute(INSERT_ALERT, (r.alert_id, r.regle, r.gravite, r.camion_id, r.mission_id, r.route_id,
                                       ts, r.details, r.lat, r.lon, r.regle, r.camion_id, r.alert_id, ts, ts))
    conn.commit()
    publier_outbox()


def publier_outbox() -> None:
    conn = pg()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT alert_id, regle, gravite, camion_id, mission_id, route_id, heure_evenement, details, lat, lon, detectee_le "
            "FROM alertes WHERE NOT publie ORDER BY detectee_le LIMIT 500 FOR UPDATE SKIP LOCKED")
        pending = cur.fetchall()
        if not pending:
            conn.commit()
            return
        p = producer()
        for row in pending:
            alert = dict(zip(ALERT_COLUMNS + ["detectee_le"], row))
            for k in ("heure_evenement", "detectee_le"):
                alert[k] = alert[k].astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            p.produce(TOPIC_ALERTES, key=alert["alert_id"], value=json.dumps(alert))
        remaining = p.flush(10)
        if remaining:
            conn.rollback()                    # rien n'est marqué : la publication sera retentée
            log.warning("Publication Kafka incomplète (%d en attente), nouvel essai au prochain batch", remaining)
            return
        cur.execute("UPDATE alertes SET publie = true WHERE alert_id = ANY(%s)", ([r[0] for r in pending],))
    conn.commit()


def upsert_positions(rows) -> None:
    conn = pg()
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO positions (camion_id, chauffeur, mission_id, route_id, heure, lat, lon, vitesse_kmh,
                                   carburant_pct, temp_moteur_c, maj_le)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (camion_id) DO UPDATE SET
                chauffeur = EXCLUDED.chauffeur, mission_id = EXCLUDED.mission_id, route_id = EXCLUDED.route_id,
                heure = EXCLUDED.heure, lat = EXCLUDED.lat, lon = EXCLUDED.lon, vitesse_kmh = EXCLUDED.vitesse_kmh,
                carburant_pct = EXCLUDED.carburant_pct, temp_moteur_c = EXCLUDED.temp_moteur_c, maj_le = now()
            WHERE EXCLUDED.heure > positions.heure      -- une position en retard ne fait pas reculer le camion
            """,
            [(r.camion_id, r.chauffeur, r.mission_id, r.route_id, _utc(r.event_time), r.lat, r.lon, r.vitesse_kmh,
              r.carburant_pct, r.temp_moteur_c) for r in rows],
        )
    conn.commit()


def upsert_kpi(rows) -> None:
    conn = pg()
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO kpi_minute (debut_minute, route_id, camions, releves, vitesse_moy, km_estimes, releves_exces)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (debut_minute, route_id) DO UPDATE SET
                camions = EXCLUDED.camions, releves = EXCLUDED.releves, vitesse_moy = EXCLUDED.vitesse_moy,
                km_estimes = EXCLUDED.km_estimes, releves_exces = EXCLUDED.releves_exces
            """,
            [(_utc(r.debut), r.route_id, r.camions, r.releves, r.vitesse_moy, r.km_estimes, r.releves_exces) for r in rows],
        )
    conn.commit()


def inserer_rejets(rows) -> None:
    conn = pg()
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO rejets (src_partition, src_offset, msg_id, motif, recu_le) VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (src_partition, src_offset) DO NOTHING",
            [(r.partition, r.offset, r.msg_id, r.motif, _utc(r.kafka_ts)) for r in rows],
        )
    conn.commit()
