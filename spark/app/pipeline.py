"""Définition des requêtes Structured Streaming : bronze → silver → gold (architecture médaillon).

  Kafka (positions, livraisons)
     ├─ q_bronze              : Kafka → Delta, brut, exactly-once : l'archive (rejeu, audit)
     │     ▼ bronze/flux (Delta, partitionné par topic)
     │  q_silver_positions    : Kafka → validation, rejets motivés, dédoublonnage dans le watermark
     │  q_silver_livraisons   : idem pour les confirmations de livraison
     │  (silver lit Kafka en parallèle de bronze au lieu de lire bronze : un saut de moins, ~20 s de
     │   latence gagnées ; les deux requêtes voient exactement les mêmes messages, aux mêmes offsets)
     ▼
  silver/positions, silver/livraisons, silver/rejets (Delta)
     │  q_fenetres            : fenêtres d'1 min par camion → EXCES_VITESSE, SURCHAUFFE, SIPHONNAGE
     │  q_arret               : état arbitraire par camion (applyInPandasWithState) → ARRET_PROLONGE
     │  q_corridor            : jointure flux/statique + UDF pandas → SORTIE_CORRIDOR
     │  q_livraison           : jointure flux/flux avec bornes de temps → LIVRAISON_SUSPECTE
     │  q_positions           : dernière position de chaque camion → PostgreSQL (carte) ; lit Kafka directement
     │  q_kpi                 : fenêtres d'1 min par corridor → PostgreSQL
     ▼
  gold/alertes (Delta) + PostgreSQL + Kafka « alertes-flotte »
"""
from __future__ import annotations

import logging
import os

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
                               TimestampType)

from . import sinks
from .config import (ARRET_S, ECART_CORRIDOR_KM, KAFKA, LAT_MAX, LAT_MIN, LIVRAISON_DISTANCE_KM, LON_MAX, LON_MIN,
                     PING_S, RESEAU, TRIGGER, VILLES, checkpoint, path)
from .geo import distance_route_km, distance_ville_km

log = logging.getLogger(__name__)

BRONZE = path("bronze", "flux")
SILVER_POS = path("silver", "positions")
SILVER_LIV = path("silver", "livraisons")
SILVER_REJ = path("silver", "rejets")
GOLD_ALERTES = path("gold", "alertes")

BRONZE_SCHEMA = StructType([
    StructField("key", StringType()), StructField("raw", StringType()), StructField("topic", StringType()),
    StructField("partition", IntegerType()), StructField("offset", LongType()),
    StructField("kafka_ts", TimestampType()), StructField("ingere_le", TimestampType()),
])
POSITION_JSON = StructType([
    StructField("msg_id", StringType()), StructField("camion_id", StringType()), StructField("chauffeur", StringType()),
    StructField("mission_id", StringType()), StructField("route_id", StringType()), StructField("event_ms", LongType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()), StructField("vitesse_kmh", DoubleType()),
    StructField("carburant_pct", DoubleType()), StructField("temp_moteur_c", DoubleType()),
])
SILVER_POS_SCHEMA = StructType([
    StructField("msg_id", StringType()), StructField("camion_id", StringType()), StructField("chauffeur", StringType()),
    StructField("mission_id", StringType()), StructField("route_id", StringType()),
    StructField("event_time", TimestampType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("vitesse_kmh", DoubleType()), StructField("carburant_pct", DoubleType()),
    StructField("temp_moteur_c", DoubleType()), StructField("src_partition", IntegerType()),
    StructField("src_offset", LongType()),
])
LIVRAISON_JSON = StructType([
    StructField("msg_id", StringType()), StructField("mission_id", StringType()), StructField("camion_id", StringType()),
    StructField("destination", StringType()), StructField("event_ms", LongType()), StructField("statut", StringType()),
])
SILVER_LIV_SCHEMA = StructType([
    StructField("msg_id", StringType()), StructField("mission_id", StringType()), StructField("camion_id", StringType()),
    StructField("destination", StringType()), StructField("statut", StringType()),
    StructField("event_time", TimestampType()),
])
REJET_SCHEMA = StructType([
    StructField("partition", IntegerType()), StructField("offset", LongType()), StructField("msg_id", StringType()),
    StructField("motif", StringType()), StructField("raw", StringType()), StructField("kafka_ts", TimestampType()),
])
ALERT_SCHEMA = StructType([
    StructField("alert_id", StringType()), StructField("regle", StringType()), StructField("gravite", StringType()),
    StructField("camion_id", StringType()), StructField("mission_id", StringType()), StructField("route_id", StringType()),
    StructField("heure_evenement", TimestampType()), StructField("details", StringType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
])


def ensure_tables(spark: SparkSession) -> None:
    """Crée les tables Delta vides au premier démarrage : les requêtes aval peuvent lire avant le premier message."""
    for table, schema, part in ((BRONZE, BRONZE_SCHEMA, "topic"), (SILVER_POS, SILVER_POS_SCHEMA, None),
                                (SILVER_LIV, SILVER_LIV_SCHEMA, None), (SILVER_REJ, REJET_SCHEMA, None),
                                (GOLD_ALERTES, ALERT_SCHEMA, None)):
        if not os.path.exists(os.path.join(table, "_delta_log")):
            writer = spark.createDataFrame([], schema).write.format("delta").mode("append")
            (writer.partitionBy(part) if part else writer).save(table)
            log.info("Table Delta créée : %s", table)


def _start(df: DataFrame, name: str, **kw):
    writer = df.writeStream.queryName(name).option("checkpointLocation", checkpoint(name)).trigger(processingTime=TRIGGER)
    for k, v in kw.items():
        writer = getattr(writer, k)(*v) if isinstance(v, tuple) else getattr(writer, k)(v)
    return writer


# --- Bronze -----------------------------------------------------------------------------

def _kafka(spark: SparkSession, topics: str, depart: str = "earliest") -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topics)
            .option("startingOffsets", depart)
            .option("maxOffsetsPerTrigger", 50000)
            .load())


def q_bronze(spark: SparkSession):
    src = _kafka(spark, "positions,livraisons")
    bronze = src.select(
        F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("raw"),
        "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingere_le"))
    return _start(bronze, "bronze", format="delta", outputMode="append", partitionBy="topic").start(BRONZE)


# --- Silver -----------------------------------------------------------------------------

def _silver_positions_batch(df: DataFrame, batch_id: int) -> None:
    df.persist()
    try:
        valid = df.where(F.col("motif").isNull()).select(*[f.name for f in SILVER_POS_SCHEMA.fields])
        sinks.delta_append(valid.coalesce(1), SILVER_POS, "silver-positions", batch_id)
        rejets = df.where(F.col("motif").isNotNull()).select(
            "partition", "offset", "msg_id", "motif", "raw", "kafka_ts")
        rows = rejets.collect()
        if rows:
            sinks.delta_append(rejets, SILVER_REJ, "silver-rejets", batch_id)
            sinks.inserer_rejets(rows)
    finally:
        df.unpersist()


def _positions_validees(src: DataFrame) -> DataFrame:
    """Lecture et contrôle qualité des positions brutes de Kafka : colonne « motif » nulle si le message est valide.
    Partagé par silver_positions et par la carte (gold_positions), pour une seule définition de « valide »."""
    j = (src
         .select("partition", "offset", F.col("timestamp").alias("kafka_ts"),
                 F.col("value").cast("string").alias("raw"))
         .select("partition", "offset", "kafka_ts", "raw", F.from_json("raw", POSITION_JSON).alias("j"))
         .select("partition", "offset", "kafka_ts", "raw", "j.*"))
    motif = (F.when(F.col("msg_id").isNull() & F.col("event_ms").isNull(), "JSON_INVALIDE")
              .when(F.col("msg_id").isNull(), "IDENTIFIANT_ABSENT")
              .when(F.col("camion_id").isNull(), "CAMION_ABSENT")
              .when(F.col("event_ms").isNull(), "HEURE_ABSENTE")
              .when(F.col("lat").isNull() | F.col("lon").isNull()
                    | ~F.col("lat").between(LAT_MIN, LAT_MAX) | ~F.col("lon").between(LON_MIN, LON_MAX), "HORS_ZONE")
              .when(F.col("vitesse_kmh").isNull() | ~F.col("vitesse_kmh").between(0, 200), "VITESSE_INVALIDE")
              .when(F.col("carburant_pct").isNull() | ~F.col("carburant_pct").between(0, 100), "CARBURANT_INVALIDE"))
    return (j.withColumn("event_time", F.expr("timestamp_millis(event_ms)"))
             .withColumn("motif", motif)
             .withColumn("src_partition", F.col("partition")).withColumn("src_offset", F.col("offset")))


def q_silver_positions(spark: SparkSession):
    prepared = (_positions_validees(_kafka(spark, "positions"))
                 # clé de dédoublonnage et temps du watermark, même pour un message illisible
                 .withColumn("cle", F.coalesce("msg_id", F.concat_ws(":", "partition", "offset")))
                 .withColumn("t", F.coalesce("event_time", "kafka_ts")))
    # Watermark d'1 min : un doublon arrivé dans la minute est écarté ; un message plus vieux que le
    # watermark est écarté lui aussi (compté par Spark dans numRowsDroppedByWatermark).
    deduped = prepared.withWatermark("t", "1 minute").dropDuplicatesWithinWatermark(["cle"])
    return _start(deduped, "silver_positions", foreachBatch=_silver_positions_batch).start()


def q_silver_livraisons(spark: SparkSession):
    j = (_kafka(spark, "livraisons")
         .select(F.from_json(F.col("value").cast("string"), LIVRAISON_JSON).alias("j")).select("j.*")
         .where(F.col("msg_id").isNotNull() & F.col("mission_id").isNotNull()
                & F.col("camion_id").isNotNull() & F.col("event_ms").isNotNull())
         .withColumn("event_time", F.expr("timestamp_millis(event_ms)"))
         .withWatermark("event_time", "1 minute").dropDuplicatesWithinWatermark(["msg_id"])
         .select(*[f.name for f in SILVER_LIV_SCHEMA.fields]))
    return _start(j, "silver_livraisons", format="delta", outputMode="append").start(SILVER_LIV)


# --- Gold : alertes ------------------------------------------------------------------------

def _positions(spark: SparkSession, watermark: str = "20 seconds") -> DataFrame:
    # 20 s de tolérance au désordre : le simulateur retarde certains messages jusqu'à 3 s.
    return spark.readStream.format("delta").option("skipChangeCommits", "true").load(SILVER_POS).withWatermark("event_time", watermark)


def _alert_writer(name: str):
    def write(df: DataFrame, batch_id: int) -> None:
        sinks.ecrire_alertes(df, batch_id, f"gold-{name}", GOLD_ALERTES)
    return write


def _fenetres_batch(df: DataFrame, batch_id: int) -> None:
    """Mode « update » : chaque batch renvoie les fenêtres modifiées ; l'alerte part dès que le seuil
    est atteint, sans attendre la fin de la fenêtre. L'upsert sur alert_id empêche les répétitions."""
    base = df.select("camion_id", "mission_id", "route_id", "lat", "lon", F.col("dernier").alias("heure_evenement"),
                     F.date_format("window.start", "yyyyMMdd'T'HHmm").alias("w"), "n", "n_exces", "v_max",
                     "n_chaud", "t_max", "baisse_carburant")
    vitesse = base.where("n_exces >= 15").select(
        F.lit("EXCES_VITESSE").alias("regle"), F.lit("MAJEURE").alias("gravite"), "*",
        F.format_string("%d relevés au-dessus de 100 km/h en 1 min (max %.0f km/h)", "n_exces", "v_max").alias("details"))
    chaud = base.where("n_chaud >= 5").select(
        F.lit("SURCHAUFFE").alias("regle"), F.lit("MAJEURE").alias("gravite"), "*",
        F.format_string("Moteur à %.0f °C (%d relevés au-dessus de 105 °C)", "t_max", "n_chaud").alias("details"))
    siphon = base.where("v_max < 3 AND n >= 10 AND baisse_carburant >= 8").select(
        F.lit("SIPHONNAGE").alias("regle"), F.lit("CRITIQUE").alias("gravite"), "*",
        F.format_string("Carburant en baisse de %.0f points en moins d'1 min, camion à l'arrêt",
                        "baisse_carburant").alias("details"))
    alerts = (vitesse.unionByName(chaud).unionByName(siphon)
              .withColumn("alert_id", F.concat_ws(":", "regle", "camion_id", "w")))
    sinks.ecrire_alertes(alerts, batch_id, "gold-fenetres", GOLD_ALERTES)


def q_fenetres(spark: SparkSession):
    agg = (_positions(spark)
           .groupBy(F.window("event_time", "1 minute"), "camion_id")
           .agg(F.count("*").alias("n"),
                F.sum(F.when(F.col("vitesse_kmh") > 100, 1).otherwise(0)).alias("n_exces"),
                F.max("vitesse_kmh").alias("v_max"),
                F.sum(F.when(F.col("temp_moteur_c") > 105, 1).otherwise(0)).alias("n_chaud"),
                F.max("temp_moteur_c").alias("t_max"),
                # premier relevé − dernier relevé : une baisse (siphonnage), pas un plein au dépôt
                (F.min_by("carburant_pct", "event_time") - F.max_by("carburant_pct", "event_time")).alias("baisse_carburant"),
                F.max("event_time").alias("dernier"),
                F.max_by("mission_id", "event_time").alias("mission_id"),
                F.max_by("route_id", "event_time").alias("route_id"),
                F.max_by("lat", "event_time").alias("lat"), F.max_by("lon", "event_time").alias("lon")))
    return _start(agg, "gold_fenetres", outputMode="update", foreachBatch=_fenetres_batch).start()


ARRET_OUT = ("alert_id string, regle string, gravite string, camion_id string, mission_id string, route_id string, "
             "heure_evenement timestamp, details string, lat double, lon double")
ARRET_STATE = "debut_ms long, alerte boolean"


def _arret_state(key, pdfs, state):
    """Pour chaque camion : depuis quand est-il arrêté hors d'une ville ? Alerte une fois au-delà de ARRET_S."""
    if state.hasTimedOut:                        # camion silencieux depuis longtemps : on libère son état
        state.remove()
        return
    pdf = pd.concat(list(pdfs)).sort_values("event_time")
    debut, alerte = state.get if state.exists else (None, False)
    hors_ville = distance_ville_km(pdf["lat"].to_numpy(), pdf["lon"].to_numpy()) > 4.0
    out = []
    for row, loin in zip(pdf.itertuples(index=False), hors_ville):
        ms = int(pd.Timestamp(row.event_time).value // 1_000_000)
        if row.vitesse_kmh >= 3 or not loin:
            debut, alerte = None, False
            continue
        if debut is None:
            debut, alerte = ms, False
        elif not alerte and ms - debut >= ARRET_S * 1000:
            alerte = True
            out.append((f"ARRET_PROLONGE:{row.camion_id}:{debut}", "ARRET_PROLONGE", "MAJEURE", row.camion_id,
                        # heure de l'alerte = franchissement du seuil (et non début de l'arrêt) : c'est le
                        # moment où la situation devient anormale, comme pour les autres règles
                        row.mission_id, row.route_id, pd.Timestamp(ms, unit="ms"),
                        f"Arrêté depuis {(ms - debut) // 1000} s hors de toute ville ou dépôt",
                        float(row.lat), float(row.lon)))
    if debut is None:
        state.remove()
    else:
        state.update((debut, alerte))
        state.setTimeoutTimestamp(max(state.getCurrentWatermarkMs(), 0) + 10 * 60 * 1000)
    if out:
        yield pd.DataFrame(out, columns=ARRET_OUT_COLS)


ARRET_OUT_COLS = [c.split()[0] for c in ARRET_OUT.split(", ")]


def q_arret(spark: SparkSession):
    alerts = (_positions(spark).groupBy("camion_id").applyInPandasWithState(
        _arret_state, ARRET_OUT, ARRET_STATE, "append", GroupStateTimeout.EventTimeTimeout))
    return _start(alerts, "gold_arret", outputMode="append", foreachBatch=_alert_writer("arret")).start()


@F.pandas_udf(DoubleType())
def _ecart_km(route_id: pd.Series, lat: pd.Series, lon: pd.Series) -> pd.Series:
    return pd.Series(distance_route_km(route_id.to_numpy(), lat.to_numpy(), lon.to_numpy()))


def q_corridor(spark: SparkSession):
    routes = spark.createDataFrame(
        [(rid, r["nom"], ECART_CORRIDOR_KM) for rid, r in RESEAU["routes"].items()],
        "route_id string, nom_route string, ecart_max_km double")
    alerts = (_positions(spark, "1 minute")
              .join(F.broadcast(routes), "route_id")                      # jointure flux / table statique
              .withColumn("ecart_km", _ecart_km("route_id", "lat", "lon"))
              .where(F.col("ecart_km") > F.col("ecart_max_km"))
              .select(F.concat_ws(":", F.lit("SORTIE_CORRIDOR"), "camion_id", "mission_id").alias("alert_id"),
                      F.lit("SORTIE_CORRIDOR").alias("regle"), F.lit("MAJEURE").alias("gravite"),
                      "camion_id", "mission_id", "route_id", F.col("event_time").alias("heure_evenement"),
                      F.format_string("À %.1f km de l'axe %s", "ecart_km", "nom_route").alias("details"),
                      "lat", "lon", "event_time")
              .dropDuplicatesWithinWatermark(["alert_id"])
              .drop("event_time"))
    return _start(alerts, "gold_corridor", outputMode="append", foreachBatch=_alert_writer("corridor")).start()


def _haversine(lat1, lon1, lat2, lon2):
    return F.lit(2 * 6371.0) * F.asin(F.sqrt(
        F.pow(F.sin(F.radians(lat2 - lat1) / 2), 2)
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2)))


def q_livraison(spark: SparkSession):
    villes = spark.createDataFrame([(c, v["nom"], v["lat"], v["lon"]) for c, v in VILLES.items()],
                                   "destination string, nom_ville string, dest_lat double, dest_lon double")
    liv = (spark.readStream.format("delta").option("skipChangeCommits", "true").load(SILVER_LIV).withWatermark("event_time", "1 minute")
           .join(F.broadcast(villes), "destination"))
    pos = (_positions(spark, "1 minute")
           .select(F.col("camion_id").alias("p_camion"), F.col("event_time").alias("p_time"),
                   F.col("lat").alias("p_lat"), F.col("lon").alias("p_lon"), F.col("route_id").alias("p_route")))
    # Jointure flux/flux bornée dans le temps : Spark sait quand oublier une position (watermark + bornes).
    # On regarde les positions des 10 s qui SUIVENT la confirmation : un vrai livreur est alors à quai.
    # (Avant la confirmation, le camion roule encore vers la destination : ce serait une fausse alerte.)
    joined = liv.join(pos, F.expr(
        "camion_id = p_camion AND p_time BETWEEN event_time AND event_time + INTERVAL 10 SECONDS"))
    alerts = (joined.withColumn("distance_km", _haversine(F.col("p_lat"), F.col("p_lon"), F.col("dest_lat"), F.col("dest_lon")))
              .where(F.col("distance_km") > LIVRAISON_DISTANCE_KM)
              .select(F.concat_ws(":", F.lit("LIVRAISON_SUSPECTE"), "mission_id").alias("alert_id"),
                      F.lit("LIVRAISON_SUSPECTE").alias("regle"), F.lit("CRITIQUE").alias("gravite"),
                      "camion_id", "mission_id", F.col("p_route").alias("route_id"),
                      F.col("event_time").alias("heure_evenement"),
                      F.format_string("Livraison confirmée à %s alors que le camion est à %.0f km de la destination",
                                      "nom_ville", "distance_km").alias("details"),
                      F.col("p_lat").alias("lat"), F.col("p_lon").alias("lon")))
    return _start(alerts, "gold_livraison", outputMode="append", foreachBatch=_alert_writer("livraison")).start()


# --- Gold : service du tableau de bord ------------------------------------------------------------

def _positions_batch(df: DataFrame, batch_id: int) -> None:
    w = Window.partitionBy("camion_id").orderBy(F.col("event_time").desc())
    latest = df.withColumn("rang", F.row_number().over(w)).where("rang = 1").collect()
    if latest:
        sinks.upsert_positions(latest)


def q_positions(spark: SparkSession):
    # La carte lit Kafka directement (même validation que silver) : position rafraîchie toutes les 2-3 s,
    # au lieu d'attendre les écritures de silver (~15 s). Pas besoin de dédoublonner : l'upsert ne garde
    # que la position la plus récente de chaque camion. Départ « latest » : seule la position actuelle compte.
    src = _positions_validees(_kafka(spark, "positions", depart="latest")).where(F.col("motif").isNull())
    return _start(src, "gold_positions", foreachBatch=_positions_batch).start()


def _kpi_batch(df: DataFrame, batch_id: int) -> None:
    rows = df.select(F.col("window.start").alias("debut"), "route_id", "camions", "releves", "vitesse_moy",
                     "km_estimes", "releves_exces").collect()
    if rows:
        sinks.upsert_kpi(rows)


def q_kpi(spark: SparkSession):
    agg = (_positions(spark)
           .groupBy(F.window("event_time", "1 minute"), "route_id")
           .agg(F.approx_count_distinct("camion_id").alias("camions"), F.count("*").alias("releves"),
                F.round(F.avg("vitesse_kmh"), 1).alias("vitesse_moy"),
                F.round(F.sum(F.col("vitesse_kmh") * PING_S / 3600), 1).alias("km_estimes"),
                F.sum(F.when(F.col("vitesse_kmh") > 100, 1).otherwise(0)).alias("releves_exces")))
    return _start(agg, "gold_kpi", outputMode="update", foreachBatch=_kpi_batch).start()


ALL_QUERIES = [q_bronze, q_silver_positions, q_silver_livraisons, q_fenetres, q_arret, q_corridor,
               q_livraison, q_positions, q_kpi]
