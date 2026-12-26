#!/bin/sh
# Panne brutale du pipeline Spark en plein flux, puis contrôle d'intégrité.
# À lancer depuis la racine du projet : sh tests/failover.sh
set -e
echo "1. Arrêt brutal (kill) du conteneur Spark…"
docker compose kill spark
sleep 15
echo "2. Redémarrage : chaque requête repart de son checkpoint"
docker compose start spark
echo "3. Attente de la reprise (90 s)…"
sleep 90
docker compose --profile test run --rm tests python exactly_once_check.py
