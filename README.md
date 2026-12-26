# spark-supervision-flotte — Supervision d'une flotte de camions en temps réel avec Spark Structured Streaming

Ce pipeline de streaming suit 150 camions de livraison sur les axes routiers du Sénégal
(Dakar, Thiès, Kaolack, Tambacounda, Saint-Louis, Ziguinchor…). Il lève des alertes métier
(siphonnage de carburant, sortie de corridor, livraison suspecte…) une vingtaine de secondes après l'événement.
Le traitement repose sur **Apache Spark Structured Streaming** et **Delta Lake** (architecture médaillon bronze → silver → gold),
avec Kafka et PostgreSQL autour.

> J'ai mis Spark Structured Streaming et Delta Lake en œuvre sur ce projet personnel, pendant ma montée en compétence
> (mon expérience Spark précédente était en batch). Les données sont simulées : camions, chauffeurs et missions sont fictifs.

![Tableau de bord](docs/tableau-de-bord.png)

> 📘 **Nouveau en data engineering ?** Le [guide complet](docs/guide-data-engineering-spark.md) explique le projet de bout en bout et chaque technologie (Kafka, Spark, Structured Streaming, Delta Lake, PostgreSQL, Docker…), avec des analogies, des schémas, des comparaisons, des exercices, des questions d'entretien et un glossaire. Aussi disponible [en PDF](docs/guide-data-engineering-spark.pdf).

---

## Architecture

### Vue d'ensemble

```mermaid
flowchart LR
    SIM["🚚 Simulateur<br/>150 camions · 1 position / 2 s<br/>+ désordre, retards, doublons,<br/>messages invalides, scénarios suspects"]

    subgraph KAFKA["Kafka"]
        KP[("positions")]
        KL[("livraisons")]
        KA[("alertes-flotte")]
    end

    subgraph SPARK["Spark Structured Streaming · 1 application, 9 requêtes"]
        B["🥉 Bronze<br/>archive brute<br/>(rejeu, audit)"]
        S["🥈 Silver<br/>validation · rejets motivés<br/>dédoublonnage"]
        G["🥇 Gold<br/>6 règles d'alerte<br/>KPI · dernières positions"]
    end

    subgraph STOCKAGE["Stockage"]
        D[("Delta Lake<br/>bronze · silver · gold")]
        PG[("PostgreSQL<br/>couche de service")]
    end

    UI["🗺️ Tableau de bord<br/>FastAPI + Leaflet<br/>localhost:8095"]

    SIM --> KP
    SIM --> KL
    KP --> B
    KL --> B
    KP --> S
    KL --> S
    S --> G
    B --> D
    S --> D
    G --> D
    G --> PG
    PG -- "outbox" --> KA
    PG --> UI

    classDef bronze fill:#f3e2d3,stroke:#a0522d,color:#3b1f0e
    classDef silver fill:#e5e9ee,stroke:#64748b,color:#1e293b
    classDef gold fill:#fdf3c4,stroke:#b8860b,color:#3d2c00
    classDef stock fill:#e0f2f1,stroke:#0f766e,color:#083d38
    class B bronze
    class S silver
    class G gold
    class D,PG stock
```

### Les 9 requêtes en détail

Chaque requête a son propre checkpoint : après une panne, chacune repart de son dernier micro-batch validé.

```mermaid
flowchart LR
    KP[("Kafka<br/>positions")]
    KL[("Kafka<br/>livraisons")]

    QB["bronze"]
    QSP["silver_positions"]
    QSL["silver_livraisons"]

    TB[("bronze/flux")]
    TSP[("silver/positions")]
    TSL[("silver/livraisons")]
    TSR[("silver/rejets<br/>+ PostgreSQL rejets")]

    QF["gold_fenetres<br/>vitesse · surchauffe · siphonnage"]
    QA["gold_arret<br/>arrêt prolongé"]
    QC["gold_corridor<br/>sortie de corridor"]
    QL["gold_livraison<br/>livraison suspecte"]
    QK["gold_kpi"]
    QGP["gold_positions"]

    TA[("gold/alertes<br/>+ PostgreSQL alertes<br/>+ Kafka alertes-flotte")]
    PK[("PostgreSQL<br/>kpi_minute")]
    PP[("PostgreSQL<br/>positions (carte)")]

    KP --> QB
    KL --> QB
    QB --> TB
    KP --> QSP
    KL --> QSL
    QSP --> TSP
    QSP --> TSR
    QSL --> TSL
    TSP --> QF
    TSP --> QA
    TSP --> QC
    TSP --> QL
    TSL --> QL
    TSP --> QK
    KP --> QGP
    QF --> TA
    QA --> TA
    QC --> TA
    QL --> TA
    QK --> PK
    QGP --> PP

    classDef bronze fill:#f3e2d3,stroke:#a0522d,color:#3b1f0e
    classDef silver fill:#e5e9ee,stroke:#64748b,color:#1e293b
    classDef gold fill:#fdf3c4,stroke:#b8860b,color:#3d2c00
    classDef sortie fill:#e0f2f1,stroke:#0f766e,color:#083d38
    class QB,TB bronze
    class QSP,QSL,TSP,TSL,TSR silver
    class QF,QA,QC,QL,QK,QGP gold
    class TA,PK,PP sortie
```

Lecture du schéma : les rectangles sont des requêtes Spark, les cylindres des tables ou des topics. La carte (`gold_positions`) lit Kafka directement pour se rafraîchir toutes les 3 à 4 s.

| Composant | Rôle |
|---|---|
| Spark 3.5.3 (PySpark, mode local, 6 cœurs) | Les 9 requêtes Structured Streaming, chacune avec son checkpoint |
| Delta Lake 3.2.1 | Tables bronze, silver et gold : transactions ACID, écritures idempotentes, lecture en flux |
| Kafka 3.8 (KRaft) | Topics `positions`, `livraisons` (entrée) et `alertes-flotte` (sortie) |
| PostgreSQL 16 | Couche de service : alertes, dernières positions, KPI, rejets, métriques de chaque micro-batch |
| Simulateur Python (aiokafka) | 150 camions sur 6 corridors, défauts de flux et scénarios suspects |
| Tableau de bord FastAPI + Leaflet | Carte en direct, fil d'alertes avec acquittement, santé du pipeline |

Silver lit **Kafka directement, en parallèle de bronze**, et non la table bronze. Les deux requêtes voient les mêmes messages aux mêmes offsets. Bronze reste l'archive brute, et silver gagne un saut (environ 20 s de latence, voir [docs/choix-techniques.md](docs/choix-techniques.md)).

---

## Les 6 règles d'alerte

| Règle | Technique Structured Streaming | Gravité |
|---|---|---|
| `EXCES_VITESSE` : au moins 15 relevés au-dessus de 100 km/h en 1 min | fenêtre fixe d'1 min par camion, mode `update` (l'alerte part dès le seuil atteint) | MAJEURE |
| `SURCHAUFFE` : au moins 5 relevés moteur au-dessus de 105 °C en 1 min | même agrégation fenêtrée | MAJEURE |
| `SIPHONNAGE` : carburant en baisse de 8 points ou plus en 1 min, camion à l'arrêt | même agrégation, avec `min_by` / `max_by` sur le temps d'événement | CRITIQUE |
| `ARRET_PROLONGE` : arrêté plus de 2 min hors de toute ville ou dépôt | état arbitraire par camion (`applyInPandasWithState`), délai d'expiration en temps d'événement | MAJEURE |
| `SORTIE_CORRIDOR` : à plus de 8 km de l'axe de sa mission | jointure flux / table statique (diffusée) + UDF pandas de distance à une polyligne | MAJEURE |
| `LIVRAISON_SUSPECTE` : livraison confirmée alors que le camion est à plus de 3 km de la destination | jointure **flux / flux** bornée dans le temps (confirmation ↔ positions des 10 s qui suivent) | CRITIQUE |

Deux requêtes gold alimentent aussi le tableau de bord : les KPI par minute et par corridor, et la dernière position de chaque camion. Cette dernière lit Kafka directement, avec la même validation que silver : la carte est rafraîchie toutes les 3 à 4 s au lieu d'attendre les écritures de silver (environ 15 s).
Les seuils sont réglés bas pour la démonstration. En production, ils viendraient d'un référentiel métier.

---

## Les points techniques

### Temps d'événement et watermark
Toutes les règles raisonnent sur l'heure du relevé du camion, et non sur l'heure d'arrivée.
Le watermark est réglé requête par requête : 20 s pour les fenêtres, 1 min pour les jointures et le dédoublonnage.
Un message arrivé après le watermark est écarté par Spark. Il reste conservé en bronze, et Spark le compte (`numRowsDroppedByWatermark`).

### Qualité des données (silver)
Chaque message invalide est rejeté avec son motif : `HORS_ZONE` (GPS hors du Sénégal), `VITESSE_INVALIDE`, `CARBURANT_INVALIDE`, `CAMION_ABSENT`, `JSON_INVALIDE`… Il est écrit dans `silver/rejets` et dans PostgreSQL.
Les doublons sont éliminés par `dropDuplicatesWithinWatermark` sur `msg_id`. L'état du dédoublonnage reste borné, car Spark l'oublie au fil du watermark.

### Exactly-once de bout en bout
- **Kafka → bronze** : les offsets sont dans le checkpoint et le puits Delta est transactionnel. Un micro-batch rejoué n'écrit rien deux fois.
- **Écritures `foreachBatch`** : Delta est rendu idempotent par `txnAppId` / `txnVersion = batch_id`. Les alertes passent par un `MERGE` sur un `alert_id` déterministe, et PostgreSQL par un upsert sur une clé déterministe.
- **Kafka « alertes-flotte »** : le puits Kafka de Spark ne garantit que « au moins une fois ». J'utilise donc le motif *outbox* : l'alerte est enregistrée en base (`publie = false`), puis publiée, puis marquée.

### Observabilité
Un `StreamingQueryListener` enregistre chaque micro-batch de chaque requête dans PostgreSQL : durée et sa décomposition, débits d'entrée et de traitement, watermark, taille de l'état, lignes écartées pour retard ou doublon.
L'onglet « Pipeline Spark » du tableau de bord affiche ces mesures. C'est grâce à elles que j'ai trouvé les goulots décrits plus bas.

### Entretien du lac Delta
Toutes les 10 minutes, un fil d'entretien purge bronze et silver au-delà de 30 minutes (`DELETE`), regroupe les petits fichiers (`OPTIMIZE`), puis efface les fichiers devenus inutiles (`VACUUM`, délai d'1 h).
Les requêtes qui lisent ces tables en flux utilisent `skipChangeCommits`, ce qui leur fait ignorer ces purges. Les alertes gold sont conservées.

---

## Tableau de bord (FastAPI + Leaflet)

Un serveur FastAPI lit la couche de service PostgreSQL et sert une seule page HTML. Il ne calcule rien : toute la logique est dans Spark.
Style « salle de contrôle » : la carte satellite occupe tout l'écran, et les indicateurs, alertes et graphiques flottent par-dessus.

- **Onglet Flotte** :
  - indicateurs : camions actifs, vitesse moyenne, alertes de l'heure, alertes à traiter, rejets, latence de détection ;
  - carte satellite (imagerie Esri, ou plan sombre au choix) des 6 corridors et des 150 camions, mise à jour toutes les 3 s, avec une couleur selon l'état (en route, alerte majeure, alerte critique, silencieux) ;
  - fil d'alertes filtrable par règle : un clic centre la carte sur le camion ; un opérateur peut **acquitter** une alerte avec un commentaire ;
  - alertes par minute et rejets par motif.
- **Onglet Pipeline Spark** : statut des 9 requêtes (active, en retard, arrêtée), durée des micro-batchs, débits, taille de l'état, watermark et son retard, lignes écartées ; latence de détection par règle (p50 et p95).

---

## Lancer le projet

Prérequis : Docker Desktop, avec environ 5 Go de RAM disponibles pour Docker.

```bash
docker compose up -d --build
```

- **Tableau de bord : http://localhost:8095**
- Interface Spark : http://localhost:4040, onglet « Structured Streaming ».
- Au premier démarrage, Spark télécharge ses dépendances, ce qui prend environ 1 minute. Les premières alertes arrivent ensuite en 1 à 2 minutes.

Pour consulter les alertes :

```bash
docker compose exec postgres psql -U postgres -d flotte \
  -c "SELECT regle, gravite, camion_id, details, detectee_le FROM alertes ORDER BY detectee_le DESC LIMIT 10;"
```

Ports exposés : tableau de bord 8095, Spark 4040, Kafka 49092, PostgreSQL 5435.

---

## Tests et résultats mesurés

Les tests tournent dans un conteneur (`--profile test`). Ils utilisent des camions de test uniques (`TST…`) et ne gênent donc pas le flux en cours. Ils lisent le lac Delta avec la bibliothèque `deltalake`, sans Spark.

| Test | Commande | Ce qui est vérifié | Résultat |
|---|---|---|---|
| Bout en bout | `docker compose --profile test run --rm tests python e2e_check.py` | 8 camions de test rejouent les 6 situations et des défauts (doublon, message en retard de 3 min, vitesse négative, GPS hors zone) : les 6 alertes attendues, une seule fois chacune, et rien de plus ; le doublon absorbé ; le retard écarté par le watermark mais conservé en bronze ; les rejets motivés ; chaque alerte publiée une seule fois sur Kafka | **17/17** |
| Panne | `sh tests/failover.sh` | Arrêt brutal (`kill`) du conteneur Spark en plein flux, puis reprise depuis les checkpoints : aucun message en double en bronze ni en silver, PostgreSQL ⊆ Delta gold, Kafka « alertes-flotte » = PostgreSQL sans doublon, les 9 requêtes repartent | **6/6** (85 560 messages, 73 alertes publiées, 0 doublon en bronze, en silver et dans Kafka) |

**Latence de détection** (heure de l'événement → alerte en base), mesurée par le test de bout en bout sur un PC portable (Windows 11, 16 Go de RAM, tout dans Docker) :

| Règle | Avant optimisation | Après |
|---|---|---|
| Excès de vitesse | 110 s | 26 s |
| Surchauffe | 113 s | 19 s |
| Siphonnage | 110 s | 27 s |
| Sortie de corridor | 112 s | 31 s |
| Arrêt prolongé (au-delà des 2 min de la règle) | 186 s | 33 s |
| Livraison suspecte | 118 s | 40 s |

### Optimisation faite grâce aux métriques
La première version mettait environ 2 minutes à lever une alerte. La décomposition des micro-batchs (`durationMs`), enregistrée par le listener, montrait que l'écriture (`addBatch`) occupait presque tout le temps. Il fallait 17 s pour écrire environ 1 000 lignes en bronze. Cinq corrections :
1. **Mémoire Java** : la mémoire du pilote était saturée (1,33 Go sur 1,4 Go) et le ramasse-miettes tournait en continu. Je l'ai portée à 1,8 Go.
2. **Un saut de moins** : silver lit Kafka au lieu de la table bronze, ce qui fait gagner environ 20 s.
3. **Plus d'`autoCompact`** : il compactait à l'intérieur de chaque écriture. Le compactage passe dans l'entretien périodique.
4. **Pas de double calcul** : le `MERGE` des alertes recalculait tout le micro-batch (agrégations, état, UDF) après le `collect()`. Il part maintenant des lignes déjà collectées.
5. **Parallélisme** : 9 requêtes se partageaient 4 cœurs. Je suis passé à 6.

Le détail de ces choix est dans [docs/choix-techniques.md](docs/choix-techniques.md).

---

## Limites et leçons

- **Latence** : 20 à 40 s, c'est correct pour de la supervision de flotte, mais loin des quelques secondes du projet Flink. Le modèle micro-batch et les écritures Delta intermédiaires (silver, puis gold) ont un coût. Le goulot restant est `silver_positions`, qui fait deux écritures Delta par micro-batch (environ 13 s). Pour aller plus loin : un cluster plutôt que le mode local, des règles urgentes appliquées directement sur le flux Kafka, ou le *Real-Time Mode* des versions récentes de Spark.
- **Magasin d'état** : RocksDB a provoqué des erreurs d'assertion avec Spark 3.5.3, avec et sans *changelog checkpointing*. L'état est petit (150 camions), donc le magasin par défaut, en mémoire et sauvegardé à chaque micro-batch, suffit.
- **`VACUUM` et lecteurs en retard** : un `VACUUM` sans délai a effacé des fichiers que des requêtes à l'arrêt devaient encore lire, et elles ont échoué au redémarrage. Le délai d'1 h n'est donc pas une précaution de forme.
- **Disque** : sans `VACUUM`, les fichiers remplacés par le compactage s'accumulaient, jusqu'à 1,6 Go en quelques heures pour 5 Mo de données utiles.
- **Installation de démonstration** : Spark en mode local, un seul broker Kafka, lac Delta sur un volume Docker. En production : un cluster Spark (Kubernetes ou Databricks), plusieurs brokers (réplication 3), lac et checkpoints sur stockage objet (S3 ou MinIO).

---

## Arborescence

```
spark/             Image Spark (PySpark 3.5.3, Delta 3.2.1) et application : pipeline.py (les 9 requêtes),
                   sinks.py (écritures idempotentes, outbox), listener.py (métriques), maintenance.py (purge)
producer/          Simulateur de flotte (Python, aiokafka)
referentiel/       Villes et corridors du Sénégal, partagés par le simulateur, Spark et le tableau de bord
postgres/          Schéma de la couche de service
dashboard/         Tableau de bord : FastAPI et une page HTML (Leaflet)
docs/              Guide complet pour débutants, choix techniques, capture d'écran
tests/             Tests bout en bout et panne / exactly-once
```

Auteur : Louis Lucien MENDY
