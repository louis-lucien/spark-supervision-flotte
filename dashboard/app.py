"""Tableau de bord de la flotte : un petit serveur FastAPI qui lit la couche de service PostgreSQL
(écrite par Spark) et sert une page HTML unique (carte Leaflet, alertes, santé du pipeline).

Le serveur ne calcule rien : toute la logique métier est dans Spark. Il ne fait que lire et présenter,
plus une seule écriture : l'acquittement d'une alerte par un opérateur (table traitement_alertes).
"""
from __future__ import annotations

import json
import os
from contextlib import contextmanager
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@postgres:5432/flotte")
RESEAU = json.loads(Path(os.getenv("RESEAU", "/srv/referentiel/reseau.json")).read_text(encoding="utf-8"))
ICI = Path(__file__).parent
# Un camion sans nouvelle position depuis ce délai est affiché « silencieux » (balise muette ?)
SILENCE_S = int(os.getenv("SILENCE_S", "30"))

# Tolérance au désordre (watermark) de chaque requête, telle que réglée dans spark/app/pipeline.py
TOLERANCE_WATERMARK_S = {"silver_positions": 60, "silver_livraisons": 60, "gold_fenetres": 20, "gold_arret": 20,
                         "gold_kpi": 20, "gold_corridor": 60, "gold_livraison": 60}

app = FastAPI(title="Supervision de flotte (Spark)")


@contextmanager
def db():
    with psycopg.connect(PG_DSN, row_factory=dict_row, autocommit=True) as conn:
        yield conn.cursor()


def lignes(sql: str, params: tuple | None = None) -> list[dict]:
    with db() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


@app.get("/")
def page():
    return FileResponse(ICI / "index.html")


@app.get("/api/reseau")
def reseau():
    """Villes et corridors : la carte trace les routes à partir du même référentiel que Spark."""
    villes = RESEAU["villes"]
    routes = {rid: {"nom": r["nom"], "points": [[villes[c]["lat"], villes[c]["lon"]] for c in r["etapes"]]}
              for rid, r in RESEAU["routes"].items()}
    return {"villes": villes, "routes": routes}


@app.get("/api/flotte")
def flotte():
    camions = lignes(f"""
        SELECT p.camion_id, p.chauffeur, p.mission_id, p.route_id, p.lat, p.lon,
               round(p.vitesse_kmh::numeric, 0) AS vitesse_kmh, round(p.carburant_pct::numeric, 0) AS carburant_pct,
               round(p.temp_moteur_c::numeric, 0) AS temp_moteur_c, p.heure,
               extract(epoch FROM now() - p.maj_le) > {SILENCE_S} AS silencieux,
               a.regle AS alerte_recente
        FROM positions p
        LEFT JOIN LATERAL (
            SELECT regle FROM alertes a
            WHERE a.camion_id = p.camion_id AND a.detectee_le > now() - interval '10 minutes'
            ORDER BY a.detectee_le DESC LIMIT 1) a ON true
        WHERE p.camion_id NOT LIKE 'TST%'
        ORDER BY p.camion_id""")
    kpi = lignes(f"""
        SELECT
          (SELECT count(*) FROM positions WHERE maj_le > now() - interval '{SILENCE_S} seconds'
                                            AND camion_id NOT LIKE 'TST%') AS camions_actifs,
          (SELECT count(*) FROM positions WHERE camion_id NOT LIKE 'TST%') AS camions_total,
          (SELECT round(avg(vitesse_kmh)::numeric, 0) FROM positions
             WHERE maj_le > now() - interval '{SILENCE_S} seconds') AS vitesse_moy,
          (SELECT count(*) FROM alertes WHERE detectee_le > now() - interval '1 hour') AS alertes_heure,
          (SELECT count(*) FROM alertes a WHERE detectee_le > now() - interval '24 hours'
             AND NOT EXISTS (SELECT 1 FROM traitement_alertes t WHERE t.alert_id = a.alert_id)) AS a_traiter,
          (SELECT count(*) FROM rejets WHERE recu_le > now() - interval '1 hour') AS rejets_heure""")[0]
    par_minute = lignes("""
        SELECT to_char(date_trunc('minute', detectee_le), 'HH24:MI') AS minute, count(*) AS n
        FROM alertes WHERE detectee_le > now() - interval '30 minutes'
        GROUP BY 1 ORDER BY 1""")
    rejets = lignes("""
        SELECT motif, count(*) AS n FROM rejets WHERE recu_le > now() - interval '1 hour'
        GROUP BY motif ORDER BY n DESC""")
    return {"camions": camions, "kpi": kpi, "alertes_par_minute": par_minute, "rejets": rejets}


@app.get("/api/alertes")
def alertes(regle: str | None = None, limite: int = 60):
    return lignes("""
        SELECT a.alert_id, a.regle, a.gravite, a.camion_id, a.mission_id, a.route_id, a.heure_evenement,
               a.details, a.lat, a.lon, a.detectee_le, a.publie,
               round(extract(epoch FROM a.detectee_le - a.heure_evenement)::numeric, 1) AS latence_s,
               t.operateur, t.commentaire, t.acquittee_le
        FROM alertes a LEFT JOIN traitement_alertes t USING (alert_id)
        WHERE (%s::text IS NULL OR a.regle = %s)
        ORDER BY a.detectee_le DESC LIMIT %s""", (regle, regle, min(limite, 200)))


class Acquittement(BaseModel):
    operateur: str = Field(min_length=1, max_length=60)
    commentaire: str | None = Field(default=None, max_length=500)


@app.post("/api/alertes/{alert_id}/acquitter")
def acquitter(alert_id: str, corps: Acquittement):
    with db() as cur:
        cur.execute("SELECT 1 FROM alertes WHERE alert_id = %s", (alert_id,))
        if cur.fetchone() is None:
            raise HTTPException(404, "Alerte inconnue")
        cur.execute("""INSERT INTO traitement_alertes (alert_id, operateur, commentaire) VALUES (%s, %s, %s)
                       ON CONFLICT (alert_id) DO NOTHING""", (alert_id, corps.operateur, corps.commentaire))
    return {"ok": True}


@app.get("/api/pipeline")
def pipeline():
    """Santé des requêtes Spark, à partir des métriques du StreamingQueryListener (table progression)."""
    requetes = lignes("""
        WITH r AS (
          SELECT * FROM progression WHERE heure > now() - interval '5 minutes')
        SELECT requete,
               count(*) AS batchs,
               round(avg(duree_ms)) AS duree_moy_ms,
               max(duree_ms) AS duree_max_ms,
               -- Débit réel : lignes reçues sur toute la fenêtre / durée de la fenêtre. (La moyenne des
               -- inputRowsPerSecond de chaque batch exagère pour les requêtes qui lisent une table Delta :
               -- silver y écrit par paquets, et Spark mesure l'arrivée sur les 2 s qui suivent le paquet.)
               round((sum(lignes_entree) / greatest(extract(epoch FROM max(heure) - min(heure)), 1))::numeric, 1) AS debit_par_s,
               -- Occupation : part du temps passée à traiter. Proche de 100 % : la requête enchaîne les
               -- micro-batchs sans pause (elle suit encore le flux en grossissant ses batchs, mais n'a plus de marge).
               round((100 * sum(duree_ms) / 1000.0 / greatest(extract(epoch FROM max(heure) - min(heure)) + max(duree_ms) / 1000.0, 1))::numeric) AS occupation_pct,
               sum(lignes_entree) AS lignes,
               max(watermark) AS watermark,
               round(extract(epoch FROM now() - max(watermark))::numeric) AS retard_s,
               (array_agg(lignes_etat ORDER BY heure DESC))[1] AS lignes_etat,
               sum(ecartees_retard) AS ecartees_retard,
               sum(doublons_ecartes) AS doublons_ecartes,
               round(extract(epoch FROM now() - max(heure))::numeric) AS dernier_batch_s
        FROM r GROUP BY requete ORDER BY requete""")
    # Fraîcheur des données = retard du watermark − tolérance au désordre réglée dans Spark (pipeline.py).
    # C'est l'âge réel des données que la requête a traitées : la vraie mesure du retard.
    for q in requetes:
        tol = TOLERANCE_WATERMARK_S.get(q["requete"])
        q["tolerance_s"] = tol
        q["fraicheur_s"] = None if q["retard_s"] is None or tol is None else max(int(q["retard_s"]) - tol, 0)
    duree = lignes("""
        SELECT requete, to_char(date_trunc('minute', heure), 'HH24:MI') AS minute, round(avg(duree_ms)) AS ms
        FROM progression WHERE heure > now() - interval '15 minutes'
        GROUP BY 1, 2 ORDER BY 1, 2""")
    # Même calcul que la vue latence_detection, limité aux 15 dernières minutes : après une reprise
    # (rejeu depuis Kafka), les alertes recalculées sur de vieux événements fausseraient la mesure.
    latence = lignes("""
        SELECT regle, count(*) AS alertes,
               round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM detectee_le - heure_evenement))::numeric, 1) AS p50_s,
               round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM detectee_le - heure_evenement))::numeric, 1) AS p95_s
        FROM alertes WHERE detectee_le > now() - interval '15 minutes'
        GROUP BY regle ORDER BY regle""")
    return {"requetes": requetes, "duree_par_minute": duree, "latence": latence}
