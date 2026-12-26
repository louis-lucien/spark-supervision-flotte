"""Entretien du lac Delta : purge des données brutes anciennes, pour que le disque ne se remplisse pas.

Analogie : bronze et silver sont des bacs de tri. Une fois le courrier traité (les alertes gold sont
écrites), on vide régulièrement les bacs. Les alertes gold, petites, sont gardées.

Trois étapes par table :
  1. DELETE : retire du « registre » Delta les lignes plus vieilles que RETENTION_MIN minutes ;
  2. OPTIMIZE : regroupe les petits fichiers écrits à chaque micro-batch (remplace l'autoCompact) ;
  3. VACUUM : efface physiquement les fichiers que plus aucune version récente n'utilise.
Les requêtes qui lisent ces tables en flux ont l'option skipChangeCommits : elles ignorent ces purges.
"""
from __future__ import annotations

import glob
import logging
import os
import shutil
import threading

from pyspark.sql import SparkSession

from .config import path

log = logging.getLogger("maintenance")

RETENTION_MIN = int(os.getenv("RETENTION_MIN", "30"))          # âge maximal des lignes bronze/silver
VACUUM_RETAIN_H = int(os.getenv("VACUUM_RETAIN_H", "1"))       # délai avant effacement physique
MAINTENANCE_MIN = int(os.getenv("MAINTENANCE_MIN", "10"))      # fréquence de l'entretien

# (table, colonne de temps utilisée pour décider qu'une ligne est ancienne)
TABLES = (
    (path("bronze", "flux"), "ingere_le"),
    (path("silver", "positions"), "event_time"),
    (path("silver", "livraisons"), "event_time"),
    (path("silver", "rejets"), "kafka_ts"),
)


def nettoyer_tmp() -> None:
    """Supprime les répertoires temporaires laissés par les exécutions Spark précédentes (avant le démarrage)."""
    for d in glob.glob("/tmp/spark-*") + glob.glob("/tmp/blockmgr-*"):
        shutil.rmtree(d, ignore_errors=True)


def entretien(spark: SparkSession) -> None:
    for table, col in TABLES:
        try:
            spark.sql(f"DELETE FROM delta.`{table}` "
                      f"WHERE {col} < current_timestamp() - INTERVAL {RETENTION_MIN} MINUTES")
            spark.sql(f"OPTIMIZE delta.`{table}`")
            spark.sql(f"VACUUM delta.`{table}` RETAIN {VACUUM_RETAIN_H} HOURS")
        except Exception as exc:  # l'entretien ne doit jamais arrêter le pipeline
            log.warning("Entretien de %s impossible : %s", table, exc)
    log.info("Entretien terminé (rétention %d min)", RETENTION_MIN)


def demarrer(spark: SparkSession) -> threading.Thread:
    stop = threading.Event()

    def boucle() -> None:
        while not stop.wait(MAINTENANCE_MIN * 60):
            entretien(spark)

    t = threading.Thread(target=boucle, name="entretien-lac", daemon=True)
    t.start()
    return t
