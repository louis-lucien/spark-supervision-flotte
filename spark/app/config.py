"""Paramètres du pipeline (variables d'environnement) et référentiel géographique."""
from __future__ import annotations

import json
import os
from pathlib import Path

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@postgres:5432/flotte")
LAKE = os.getenv("LAKE", "/data/lake")
CHECKPOINTS = os.getenv("CHECKPOINTS", "/data/checkpoints")
TRIGGER = os.getenv("TRIGGER", "2 seconds")
TOPIC_ALERTES = os.getenv("TOPIC_ALERTES", "alertes-flotte")

# Seuils des règles (réglés bas pour la démonstration : un arrêt de 2 min suffit à alerter)
ARRET_S = int(os.getenv("ARRET_S", "120"))
ECART_CORRIDOR_KM = float(os.getenv("ECART_CORRIDOR_KM", "8"))
LIVRAISON_DISTANCE_KM = float(os.getenv("LIVRAISON_DISTANCE_KM", "3"))
PING_S = float(os.getenv("PING_S", "2"))

RESEAU = json.loads(Path(os.getenv("RESEAU", "/opt/referentiel/reseau.json")).read_text(encoding="utf-8"))
VILLES = RESEAU["villes"]
ROUTES = {rid: [(VILLES[c]["lat"], VILLES[c]["lon"]) for c in r["etapes"]] for rid, r in RESEAU["routes"].items()}

# Emprise du Sénégal (avec marge) : une position hors de ce rectangle est un GPS défaillant.
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 12.0, 16.9, -17.7, -11.2


def path(*parts: str) -> str:
    return "/".join([LAKE, *parts])


def checkpoint(name: str) -> str:
    return f"{CHECKPOINTS}/{name}"
