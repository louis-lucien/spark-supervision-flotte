"""Point d'entrée : une application Spark (mode local) qui exécute toutes les requêtes du pipeline.

Chaque requête a son propre checkpoint : après un arrêt brutal, chacune repart exactement de son
dernier micro-batch validé. Si une requête échoue, l'application s'arrête et Docker la relance.
"""
from __future__ import annotations

import logging
import os
import time

import psycopg
from pyspark.sql import SparkSession

from .config import PG_DSN
from . import maintenance
from .listener import ProgressListener
from .pipeline import ALL_QUERIES, ensure_tables

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
log = logging.getLogger("pipeline")


def wait_for_postgres() -> None:
    for attempt in range(60):
        try:
            psycopg.connect(PG_DSN).close()
            return
        except psycopg.OperationalError as exc:
            log.warning("PostgreSQL indisponible (%s), nouvel essai", exc)
            time.sleep(2)
    raise RuntimeError("PostgreSQL injoignable")


def build_session() -> SparkSession:
    return (SparkSession.builder
            .appName("flotte-supervision")
            .master(os.getenv("SPARK_MASTER", "local[4]"))
            .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1400m"))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "3"))
            # État des requêtes : magasin par défaut (en mémoire, sauvegardé à chaque micro-batch dans le
            # checkpoint). L'état est petit (~150 camions) ; RocksDB s'est montré instable ici (Spark 3.5).
            .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            # Pas d'autoCompact : il compactait à l'intérieur de chaque écriture (plusieurs secondes par
            # micro-batch). Le compactage (OPTIMIZE) est fait par l'entretien, toutes les 10 min (maintenance.py).
            .config("spark.databricks.delta.autoCompact.enabled", "false")
            # VACUUM avec une rétention d'1 h (le défaut de Delta impose 7 jours) : voir maintenance.py
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def main() -> None:
    wait_for_postgres()
    maintenance.nettoyer_tmp()
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressListener())
    ensure_tables(spark)
    for start in ALL_QUERIES:
        q = start(spark)
        log.info("Requête lancée : %s", q.name)
    maintenance.demarrer(spark)
    spark.streams.awaitAnyTermination()
    for q in spark.streams.active:
        if q.exception():
            log.error("La requête %s a échoué : %s", q.name, q.exception())
    raise SystemExit(1)


if __name__ == "__main__":
    main()
