"""Écouteur de progression : chaque micro-batch de chaque requête est enregistré dans PostgreSQL.

Le tableau de bord en tire le débit, la durée des batchs, le watermark, la taille de l'état et
le nombre de lignes écartées (trop en retard, ou doublons) par chaque opérateur avec état.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

import psycopg
from pyspark.sql.streaming import StreamingQueryListener

from .config import PG_DSN

log = logging.getLogger(__name__)


def _ts(value: str | None):
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


class ProgressListener(StreamingQueryListener):
    def __init__(self) -> None:
        super().__init__()
        self._conn: psycopg.Connection | None = None

    def _db(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(PG_DSN, autocommit=True)
        return self._conn

    def onQueryStarted(self, event) -> None:
        log.info("Requête démarrée : %s", event.name)

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        if event.exception:
            log.error("Requête arrêtée sur erreur (%s) : %s", event.id, event.exception)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        try:
            ops = p.stateOperators or []
            dropped_late = sum(o.numRowsDroppedByWatermark for o in ops)
            dup = 0
            for o in ops:
                metrics = o.customMetrics or {}
                dup += int(metrics.get("numDroppedDuplicateRows", 0))
            self._db().execute(
                """
                INSERT INTO progression (requete, run_id, batch_id, heure, lignes_entree, entree_par_s, traite_par_s,
                                         duree_ms, watermark, lignes_etat, ecartees_retard, doublons_ecartes, details)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (requete, run_id, batch_id) DO NOTHING
                """,
                (p.name, str(p.runId), p.batchId, _ts(p.timestamp), p.numInputRows,
                 p.inputRowsPerSecond, p.processedRowsPerSecond, (p.durationMs or {}).get("triggerExecution"),
                 _ts((p.eventTime or {}).get("watermark")), sum(o.numRowsTotal for o in ops),
                 dropped_late, dup, json.dumps({"durationMs": p.durationMs})),
            )
        except Exception as exc:  # la supervision ne doit jamais arrêter le pipeline
            log.warning("Progression non enregistrée (%s) : %s", p.name, exc)
            self._conn = None
