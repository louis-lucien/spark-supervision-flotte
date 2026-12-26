# Guide complet : du débutant à l'ingénieur data Spark

Ce guide s'adresse à quelqu'un qui débute en data engineering. Il part de zéro et explique, à travers un vrai projet (la supervision d'une flotte de 150 camions au Sénégal) :

- **ce qu'est une architecture de données** et pourquoi on la découpe en couches ;
- **chaque technologie du projet** : Kafka, Spark, Structured Streaming, Delta Lake, PostgreSQL, Docker, Python et ses bibliothèques, FastAPI, Leaflet, Git (récapitulatif en [partie 8.7](#87-récapitulatif--toutes-les-technologies-du-projet)) ;
- **comment Spark fonctionne à l'intérieur**, ce qu'il faut absolument savoir, ses avantages et ses limites ;
- **comment Spark se compare** à Flink, Kafka Streams, pandas, DuckDB, Snowflake, etc. ;
- **comment on rend un pipeline fiable, rapide et exploitable** en production ;
- **comment progresser** : exercices sur le projet, questions d'entretien, glossaire.

Chaque notion est d'abord expliquée avec une image de la vie courante, puis précisément, puis avec le code du projet.

> **Conseil de lecture** : lisez les parties 1 à 4 d'une traite (les bases). Si un mot vous bloque, la partie 0 et le glossaire (partie 15) l'expliquent. Les parties 5 à 8 sont le cœur technique : prenez votre temps, ouvrez le code à côté. Les parties 9 à 13 se lisent quand vous voulez passer au niveau « ingénieur ».

---

## Sommaire

0. [Avant de commencer : le vocabulaire de base](#0-avant-de-commencer--le-vocabulaire-de-base)
1. [Le problème à résoudre](#1-le-problème-à-résoudre)
2. [Les notions de base du data engineering](#2-les-notions-de-base-du-data-engineering)
3. [L'architecture d'une plateforme de données](#3-larchitecture-dune-plateforme-de-données)
4. [Kafka : le tapis roulant des messages](#4-kafka--le-tapis-roulant-des-messages)
5. [Spark : le moteur de calcul distribué](#5-spark--le-moteur-de-calcul-distribué)
6. [Structured Streaming : Spark en temps réel](#6-structured-streaming--spark-en-temps-réel)
7. [Delta Lake : un lac de données fiable](#7-delta-lake--un-lac-de-données-fiable)
8. [Les autres technologies du projet : PostgreSQL, Docker, Python, FastAPI, Leaflet, Git](#8-les-autres-technologies-du-projet)
9. [Le projet de bout en bout : la vie d'un message](#9-le-projet-de-bout-en-bout--la-vie-dun-message)
10. [Fiabilité : exactly-once, pannes et idempotence](#10-fiabilité--exactly-once-pannes-et-idempotence)
11. [Performance : diagnostiquer et optimiser](#11-performance--diagnostiquer-et-optimiser)
12. [Spark face aux autres technologies](#12-spark-face-aux-autres-technologies)
13. [Passer en production](#13-passer-en-production)
14. [Devenir ingénieur data Spark : parcours, exercices, entretien](#14-devenir-ingénieur-data-spark--parcours-exercices-entretien)
15. [Glossaire](#15-glossaire)

---

## 0. Avant de commencer : le vocabulaire de base

Ce guide utilise des mots d'informatique que l'on croise partout. Cette partie les explique une fois pour toutes, avec une image simple. Les mots plus spécialisés (Spark, Kafka, Delta…) sont expliqués dans leur partie, et **tous** sont repris dans le [glossaire](#15-glossaire) à la fin, par ordre alphabétique.

> **Astuce** : un mot en *italique* entre parenthèses, comme (*throughput*), est le terme anglais. C'est celui que vous lirez dans la documentation et entendrez en entretien : retenez les deux.

### 0.1 La machine

| Mot | Ce que c'est | Image de la vie courante |
|---|---|---|
| **Serveur** | un ordinateur (ou un programme) qui rend un service à d'autres : stocker des données, répondre à des pages web… | le guichet d'une administration : il attend les demandes et y répond |
| **CPU, cœur** | le processeur, la partie qui calcule. Un processeur a plusieurs **cœurs**, chacun peut faire un calcul en même temps que les autres | les cuisiniers d'une cuisine : 6 cœurs = 6 cuisiniers qui travaillent en parallèle |
| **RAM (mémoire vive)** | la mémoire de travail, très rapide mais effacée quand on éteint | le plan de travail de la cuisine : rapide d'accès, mais limité en place |
| **Disque** | le stockage durable (SSD, disque dur), plus lent que la RAM | le placard : on y range tout, mais il faut aller chercher |
| **Processus** | un programme en cours d'exécution, avec sa propre mémoire | un restaurant ouvert |
| **Thread (fil d'exécution)** | une suite d'instructions à l'intérieur d'un processus. Un processus peut avoir plusieurs threads qui travaillent en même temps | les serveurs d'un même restaurant |
| **Cluster, nœud** | un groupe de machines qui travaillent ensemble ; chaque machine est un **nœud** | une chaîne de restaurants ; chaque restaurant est un nœud |
| **Distribué** | un calcul ou un stockage réparti sur plusieurs machines | un déménagement fait par dix personnes au lieu d'une |
| **Cloud** | des machines louées à la demande chez un fournisseur (AWS, Azure, Google Cloud) | louer une voiture au lieu d'en acheter une |

### 0.2 Les programmes et les langages

| Mot | Ce que c'est | Image |
|---|---|---|
| **Open source** | logiciel dont le code est public et gratuit ; tout le monde peut l'utiliser et l'améliorer. Spark, Kafka, Delta, PostgreSQL le sont | une recette publiée que chacun peut cuisiner et améliorer |
| **Python** | le langage du projet, simple à lire, très utilisé en données | — |
| **Java, Scala, JVM** | Java et Scala sont deux langages. Ils tournent dans la **JVM** (*Java Virtual Machine*), un programme qui exécute leur code. Spark et Kafka sont écrits en Scala et Java | la JVM est une salle de spectacle : Java et Scala sont des troupes qui jouent dedans |
| **Bibliothèque** (*library*) | du code déjà écrit, qu'on importe pour ne pas tout refaire (pandas, FastAPI…) | une boîte à outils |
| **Framework** | une bibliothèque qui impose une façon d'organiser son programme | un plan de maison prêt à remplir |
| **API** | la façon officielle de demander quelque chose à un programme : la liste des fonctions ou des adresses web qu'il accepte | le menu d'un restaurant : on commande ce qui est au menu, sans entrer en cuisine |
| **Configuration** | les réglages d'un programme, écrits hors du code (variables, fichiers) | les boutons d'un four : même four, cuissons différentes |
| **Variable d'environnement** | un réglage passé au programme au démarrage (ex. `ACCEL=60`) | une consigne collée sur la porte avant d'ouvrir |
| **Log (journal)** | le texte qu'un programme écrit pour dire ce qu'il fait ; on le lit quand quelque chose ne va pas | le carnet de bord d'un navire |

### 0.3 Les données

| Mot | Ce que c'est | Image |
|---|---|---|
| **Donnée, enregistrement, ligne** | une information unitaire ; en tableau, une **ligne** (*row*) | une fiche dans un fichier |
| **Colonne, champ** | une caractéristique de chaque ligne (`vitesse`, `camion_id`) | une case de la fiche |
| **Table** | un ensemble de lignes qui ont les mêmes colonnes | un classeur de fiches |
| **Schéma** | la liste des colonnes et de leur type (texte, nombre, date) | le modèle de la fiche à remplir |
| **JSON** | un format texte très courant pour échanger des données : `{"camion_id": "SN-TRK-010", "vitesse": 62}` | une fiche écrite à la main, lisible par tous |
| **Base de données** | un logiciel qui stocke des tables et répond à des questions dessus (PostgreSQL) | une bibliothèque avec son bibliothécaire |
| **SQL** | le langage pour interroger une base : `SELECT camion_id FROM alertes WHERE regle = 'SIPHON'` | la question posée au bibliothécaire |
| **Requête** (*query*) | une question posée en SQL. Dans Spark Streaming, une **requête de streaming** est un calcul qui tourne en continu | une commande passée au restaurant |
| **Index** | une structure qui permet de retrouver vite des lignes sans tout lire | l'index à la fin d'un livre |
| **Transaction, commit** | un groupe de modifications appliqué **en entier ou pas du tout** ; le **commit** est le moment où il devient définitif | un virement bancaire : l'argent quitte un compte et arrive sur l'autre, jamais l'un sans l'autre |
| **Jointure** (*join*) | combiner deux tables par une colonne commune (positions + référentiel des camions par `camion_id`) | relier la fiche d'un élève à celle de sa classe |
| **Agrégation** | résumer plusieurs lignes en une (moyenne, somme, comptage) | calculer la moyenne de la classe |
| **Doublon, dédoublonnage** | la même information reçue deux fois ; le dédoublonnage la supprime | un SMS reçu en double |
| **Pipeline** | une chaîne d'étapes que les données traversent automatiquement | une chaîne de montage d'usine |

### 0.4 Le réseau et le web

| Mot | Ce que c'est | Image |
|---|---|---|
| **Réseau** | les machines reliées entre elles pour échanger | le réseau routier |
| **Adresse, `localhost`** | l'adresse d'une machine ; `localhost` veut dire « cette machine-ci » | l'adresse d'un immeuble |
| **Port** | le numéro qui désigne un programme sur une machine : `localhost:8095` est le tableau de bord, `localhost:4040` l'interface Spark | le numéro d'appartement dans l'immeuble |
| **HTTP, URL** | le protocole du web ; une URL est l'adresse d'une page (`http://localhost:8095`) | la façon de rédiger une lettre et l'adresse sur l'enveloppe |
| **Client, serveur web** | le navigateur (client) demande une page, le serveur la renvoie | le client et le serveur au restaurant |
| **Endpoint, API REST** | une adresse web qui renvoie des données plutôt qu'une page (ex. `/api/flotte`) ; REST est la manière la plus courante de les organiser | un guichet spécialisé : « ici, les alertes » |
| **CDN** | un réseau de serveurs qui distribue des fichiers publics (bibliothèques JavaScript, tuiles de carte) près de l'utilisateur | des dépôts régionaux d'un même grossiste |

### 0.5 Le temps et la mesure

| Mot | Ce que c'est |
|---|---|
| **ms** | milliseconde : un millième de seconde |
| **Horodatage** (*timestamp*) | une date et une heure précises attachées à une donnée |
| **Latence** | combien de temps il faut pour obtenir un résultat (voir 2.3) |
| **Débit** (*throughput*) | combien de données sont traitées par seconde (voir 2.3) |
| **KPI** | indicateur clé (*key performance indicator*) : un chiffre suivi par le métier, comme le nombre d'alertes par minute |
| **Temps réel** | ici, « en quelques secondes » ; pas forcément instantané |

Avec ces mots en tête, tout le reste du guide se lit sans dictionnaire.

---

## 1. Le problème à résoudre

### 1.1 Le besoin métier

Une entreprise de transport possède **150 camions** qui livrent des marchandises sur les grands axes du Sénégal : Dakar → Saint-Louis, Dakar → Touba, Dakar → Tambacounda, Kaolack → Ziguinchor, Saint-Louis → Matam, Tambacounda → Kédougou.

Chaque camion porte un boîtier GPS qui envoie **toutes les 2 secondes** :
- sa position (latitude, longitude) ;
- sa vitesse ;
- son niveau de carburant ;
- la température de son moteur.

Quand une livraison est faite, le chauffeur la **confirme** sur une application.

Le responsable d'exploitation veut être **prévenu vite** quand quelque chose d'anormal se passe :

| Situation | Pourquoi c'est grave |
|---|---|
| **Excès de vitesse** répété | risque d'accident, amendes |
| **Surchauffe du moteur** | panne imminente, camion immobilisé |
| **Siphonnage** : le carburant baisse alors que le camion est à l'arrêt | vol de carburant |
| **Arrêt prolongé** hors de toute ville | panne, accident, agression, détour non autorisé |
| **Sortie de corridor** : le camion s'éloigne de sa route | détour, vol de marchandise |
| **Livraison suspecte** : livraison confirmée alors que le camion est loin de la destination | fraude |

### 1.2 Pourquoi c'est un problème de « data engineering »

À première vue, on pourrait écrire un petit programme qui lit chaque message et vérifie une condition. Mais :

- **Volume** : 150 camions × 1 message / 2 s = **75 messages par seconde**, soit 6,5 millions par jour. Avec 10 000 camions, ce serait 430 millions par jour.
- **Temps** : beaucoup de règles portent sur une **durée** (« plus de 15 relevés en 1 minute », « arrêté depuis plus de 2 minutes »). Il faut donc **se souvenir** du passé : c'est ce qu'on appelle l'**état**.
- **Désordre** : sur un réseau mobile, les messages arrivent **en retard**, **dans le désordre**, parfois **en double**, parfois **corrompus**.
- **Pannes** : si le programme plante, il ne doit **ni perdre** de messages, **ni envoyer deux fois** la même alerte.
- **Plusieurs usages** : les mêmes données servent aux alertes, à la carte en direct, aux statistiques, et doivent être **archivées** pour les audits.

Le data engineering, c'est exactement cela : **construire des systèmes qui transportent, nettoient, transforment et servent des données de façon fiable, à l'échelle.**

### 1.3 Ce que fait le projet, en une image

> **Analogie : une tour de contrôle aérien.**
> Les camions sont des avions qui envoient leur position. Kafka est la radio qui reçoit et garde tous les messages. Spark est l'équipe de contrôleurs qui surveille en permanence, applique les règles et lève les alarmes. Delta Lake est la boîte noire qui archive tout. Le tableau de bord est l'écran radar de la salle de contrôle.

```mermaid
flowchart LR
    C["🚚 Camions<br/>GPS toutes les 2 s"] --> K["📻 Kafka<br/>reçoit et garde<br/>les messages"]
    K --> S["🧠 Spark<br/>nettoie, surveille,<br/>applique les règles"]
    S --> D["🗄️ Delta Lake<br/>archive fiable"]
    S --> P["📋 PostgreSQL<br/>données prêtes<br/>à afficher"]
    P --> T["🗺️ Tableau de bord<br/>carte + alertes"]
```

---

## 2. Les notions de base du data engineering

### 2.1 Batch et streaming

> **Analogie : le courrier et le téléphone.**
> Le **batch**, c'est le facteur : il passe une fois par jour avec un gros paquet de lettres, vous les traitez toutes d'un coup. Le **streaming**, c'est le téléphone : chaque information arrive dès qu'elle existe, et vous réagissez tout de suite.

| | Batch (traitement par lots) | Streaming (traitement en flux) |
|---|---|---|
| Données | un ensemble **fini** (le fichier d'hier) | un flux **infini** (les messages qui arrivent) |
| Quand | à heure fixe (chaque nuit, chaque heure) | en continu |
| Latence | minutes à heures | secondes ou moins |
| Exemple | rapport de ventes mensuel | détection de fraude, alertes |
| Difficulté | plus simple | état, désordre, retards, pannes |

Ce projet est un projet de **streaming** : une alerte de siphonnage qui arrive le lendemain ne sert à rien.

### 2.2 Événement, temps d'événement, temps de traitement

Un **événement** est un fait qui s'est produit à un instant donné : « le camion SN-TRK-010 était à telle position à 12:59:12 ».

Il existe **deux horloges**, et les confondre est l'erreur de débutant la plus courante :

| Horloge | Définition | Exemple |
|---|---|---|
| **Temps d'événement** (*event time*) | quand le fait s'est produit, écrit **dans** le message par le camion | 12:59:12 |
| **Temps de traitement** (*processing time*) | quand le système le traite | 12:59:20 (8 s plus tard) |

Si un camion traverse une zone sans réseau pendant 3 minutes, ses messages arrivent tous d'un coup à la sortie de la zone. Si on raisonnait en temps de traitement, on croirait qu'il a envoyé 90 messages en 1 seconde. **Les règles métier doivent toujours raisonner en temps d'événement.**

### 2.3 Latence et débit

- **Latence** : le temps entre l'événement et le résultat (ici : entre le relevé du camion et l'alerte dans la base). Mesurée dans ce projet : **environ 20 à 40 secondes**.
- **Débit** (*throughput*) : la quantité traitée par seconde (ici : environ 75 messages/s, le système en supporte bien plus).

Les deux sont souvent en tension : traiter par gros paquets augmente le débit, mais aussi la latence.

### 2.4 Données structurées, formats et schéma

Les messages du projet sont en **JSON** :

```json
{"msg_id": "4443b483-…", "camion_id": "SN-TRK-010", "chauffeur": "Cheikh Sow",
 "mission_id": "M-SN-TRK-010-0003", "route_id": "N1-EST", "event_ms": 1798289952000,
 "lat": 14.3390, "lon": -16.4110, "vitesse_kmh": 82, "carburant_pct": 64, "temp_moteur_c": 88}
```

- Le **schéma**, c'est la liste des champs et de leurs types (`lat` est un nombre décimal, `camion_id` un texte…).
- **JSON** est pratique pour échanger, mais lent et lourd à stocker en masse.
- **Parquet** est le format de stockage analytique de référence : **en colonnes** (on ne lit que les colonnes utiles), **compressé**, avec le schéma inclus. Delta Lake (partie 7) stocke ses données en Parquet.

> **Analogie : le classeur.** JSON, c'est une pile de fiches où chaque fiche contient tout. Parquet, c'est un classeur où chaque colonne est rangée à part : pour calculer la vitesse moyenne, on ne sort que le tiroir « vitesse ».

### 2.5 La qualité des données

Les données réelles sont sales. Le simulateur du projet injecte volontairement les défauts qu'on rencontre en vrai :

| Défaut | Exemple | Ce que fait le pipeline |
|---|---|---|
| Message **invalide** | vitesse négative, GPS en plein océan, JSON cassé | **rejeté avec son motif** (`VITESSE_INVALIDE`, `HORS_ZONE`, `JSON_INVALIDE`…) |
| **Doublon** | l'application renvoie le même message | **éliminé** (dédoublonnage sur `msg_id`) |
| **Retard** | message arrivé 3 minutes après | **écarté** des calculs temps réel, mais **conservé** dans l'archive |
| **Désordre** | le message de 12:00:04 arrive avant celui de 12:00:02 | **toléré** grâce au watermark (partie 6) |

Règle d'or : **on ne jette jamais une donnée en silence.** Un rejet est enregistré avec son motif, pour pouvoir l'analyser.

---

## 3. L'architecture d'une plateforme de données

### 3.1 Les cinq étapes de toute plateforme

```mermaid
flowchart LR
    A["1. Collecte<br/>(ingestion)"] --> B["2. Transport<br/>(file de messages)"]
    B --> C["3. Traitement<br/>(nettoyage, calculs)"]
    C --> D["4. Stockage<br/>(lac, entrepôt)"]
    D --> E["5. Service<br/>(API, tableau de bord)"]
```

| Étape | Dans ce projet | Autres outils courants |
|---|---|---|
| Collecte | simulateur Python (les boîtiers GPS) | applications, capteurs IoT, Debezium (CDC) |
| Transport | **Kafka** | RabbitMQ, Pulsar, AWS Kinesis, Google Pub/Sub |
| Traitement | **Spark Structured Streaming** | Flink, Kafka Streams, Beam/Dataflow, dbt (batch) |
| Stockage | **Delta Lake** + PostgreSQL | Iceberg, Hudi, Snowflake, BigQuery |
| Service | **FastAPI** + page web | Grafana, Superset, Power BI, API REST |

### 3.2 L'architecture médaillon : bronze, silver, gold

C'est l'idée la plus importante de l'architecture de ce projet.

> **Analogie : une raffinerie.** Le pétrole brut (bronze) arrive tel quel. On le raffine en carburant propre (silver). Puis on le transforme en produits finis vendus au client (gold). On garde toujours une réserve de brut : si on se trompe dans le raffinage, on peut recommencer.

| Couche | Contenu | Règle | Dans le projet |
|---|---|---|---|
| 🥉 **Bronze** | données **brutes**, telles qu'elles sont arrivées | on ne modifie rien, on garde tout | `bronze/flux` : chaque message Kafka, même invalide ou en retard |
| 🥈 **Silver** | données **propres** : validées, typées, dédoublonnées | une seule version de la vérité | `silver/positions`, `silver/livraisons`, `silver/rejets` |
| 🥇 **Gold** | données **métier**, prêtes à l'usage | une table par besoin | `gold/alertes`, positions pour la carte, KPI par minute |

**Pourquoi trois couches et pas une seule ?**
- **Rejouer** : si une règle avait un bug, on corrige et on recalcule silver et gold à partir de bronze. Sans bronze, les données d'origine seraient perdues.
- **Séparer les responsabilités** : le nettoyage est fait une fois (silver), toutes les règles en profitent.
- **Auditer** : on peut prouver ce qui a été reçu et quand.

```mermaid
flowchart LR
    K[("Kafka")] --> B["🥉 Bronze<br/>brut, complet"]
    K --> S["🥈 Silver<br/>propre, dédoublonné"]
    S --> G1["🥇 Alertes"]
    S --> G2["🥇 KPI"]
    K --> G3["🥇 Positions carte"]
    B -. "rejeu en cas de bug" .-> S

    classDef bronze fill:#f3e2d3,stroke:#a0522d,color:#3b1f0e
    classDef silver fill:#e5e9ee,stroke:#64748b,color:#1e293b
    classDef gold fill:#fdf3c4,stroke:#b8860b,color:#3d2c00
    class B bronze
    class S silver
    class G1,G2,G3 gold
```

> **Un choix du projet à remarquer** : en théorie, silver lit bronze. Ici, silver lit **Kafka directement, en parallèle** de bronze. On a mesuré que le saut bronze → silver coûtait environ 20 s de latence. Bronze reste l'archive complète, et les deux couches voient exactement les mêmes messages. Un bon ingénieur adapte les modèles à ses contraintes, en le documentant.

### 3.3 Lambda, Kappa et lakehouse

Trois termes que vous entendrez en entretien :

- **Architecture Lambda** : deux chaînes en parallèle, une en **batch** (exacte mais lente) et une en **streaming** (rapide mais approximative), fusionnées à la fin. Inconvénient : le même calcul est écrit deux fois.
- **Architecture Kappa** : **tout est un flux**. Le batch n'est qu'un rejeu du flux depuis le début. Plus simple : un seul code. **Ce projet est de type Kappa** : tout passe par Kafka et Structured Streaming.
- **Lakehouse** : un **lac de données** (fichiers bon marché sur disque ou stockage objet) auquel on ajoute les garanties d'un **entrepôt** (transactions, schéma, mises à jour). C'est le rôle de Delta Lake, Iceberg ou Hudi. **Ce projet est un petit lakehouse.**

---

## 4. Kafka : le tapis roulant des messages

### 4.1 C'est quoi, Kafka ?

**Apache Kafka** est une plateforme de **streaming d'événements** : un système qui reçoit des messages, les **range dans l'ordre**, les **garde** un certain temps, et les laisse **lire par autant de programmes que nécessaire**.

> **Analogie : un tapis roulant avec un registre.** Les camions déposent leurs messages sur un tapis roulant. Chaque message reçoit un numéro d'ordre. Plusieurs équipes lisent le tapis, chacune à son rythme, chacune avec son propre marque-page. Les messages restent sur le tapis plusieurs heures, même après avoir été lus. Une équipe qui arrive en retard peut donc tout relire depuis le début.

Kafka a été créé chez **LinkedIn** (2011) pour faire circuler des milliards d'événements par jour (clics, pages vues, journaux). Il est devenu un projet Apache, et l'entreprise **Confluent** a été fondée par ses créateurs. C'est aujourd'hui le standard du transport d'événements en temps réel.

**Ce qu'il faut bien comprendre** : Kafka n'est **pas une simple file d'attente** où un message disparaît une fois lu. C'est un **journal** (*log*) : une liste de messages, ajoutés à la fin, jamais modifiés, qu'on peut relire. C'est ce qui rend possible le **rejeu** après une panne ou un bug.

### 4.2 À quoi sert Kafka dans ce projet

Kafka **découple** les producteurs (les camions) des consommateurs (Spark) :

| Sans Kafka | Avec Kafka |
|---|---|
| si Spark tombe, les messages des camions sont **perdus** | les messages **attendent** dans Kafka (6 h ici), Spark rattrape au redémarrage |
| chaque nouveau besoin oblige à modifier les camions | on ajoute un consommateur (ici : bronze, silver, la carte) sans toucher aux camions |
| un pic de trafic fait tomber le traitement | Kafka encaisse le pic, Spark avance à son rythme (`maxOffsetsPerTrigger`) |
| impossible de recalculer le passé | on relit le topic depuis un offset donné |

Les trois topics du projet :

| Topic | Écrit par | Lu par | Contenu |
|---|---|---|---|
| `positions` | simulateur | bronze, silver_positions, gold_positions | relevés GPS (75 par seconde) |
| `livraisons` | simulateur | bronze, silver_livraisons | confirmations de livraison |
| `alertes-flotte` | Spark (outbox) | un système en aval (SMS, centre d'appel…) | les alertes |

### 4.3 Les notions essentielles

#### Message, topic, partition, offset

| Notion | Définition | Dans le projet |
|---|---|---|
| **Message** (*record*) | une **clé**, une **valeur** (des octets), un **horodatage**, des en-têtes | clé = `camion_id`, valeur = le JSON du relevé |
| **Topic** | une catégorie de messages, comme une table ou un dossier | `positions`, `livraisons`, `alertes-flotte` |
| **Partition** | un topic est découpé en partitions ; chacune est un journal ordonné indépendant | **3 partitions** par topic |
| **Offset** | le numéro d'ordre d'un message **dans sa partition** (0, 1, 2…) | Spark le note dans son checkpoint |
| **Segment** | une partition est stockée sur disque en fichiers successifs (segments) | 50 Mo par segment ici |

```mermaid
flowchart LR
    P["Simulateur<br/>(producteur)"] -->|"clé = camion_id"| T
    subgraph T["Topic « positions » (3 partitions)"]
        P0["Partition 0<br/>offsets 0 · 1 · 2 · 3 · …"]
        P1["Partition 1<br/>offsets 0 · 1 · 2 · …"]
        P2["Partition 2<br/>offsets 0 · 1 · 2 · 3 · 4 · …"]
    end
    T --> C1["Spark bronze<br/>marque-page : 0→12034, 1→11870, 2→12211"]
    T --> C2["Spark silver<br/>son propre marque-page"]
    T --> C3["Spark carte<br/>son propre marque-page"]
```

#### La clé et l'ordre des messages

Kafka choisit la partition d'un message à partir de sa **clé** (par un calcul de *hachage*) : **la même clé va toujours dans la même partition**. Comme la clé est `camion_id`, tous les messages d'un même camion sont dans la même partition, **dans l'ordre où ils ont été envoyés**.

**Règle à retenir** : Kafka garantit l'ordre **à l'intérieur d'une partition**, jamais entre partitions. Si l'ordre compte pour une entité (un camion, un compte bancaire), on utilise son identifiant comme clé.

Sans clé, les messages sont répartis entre les partitions pour équilibrer la charge, mais l'ordre est perdu.

#### Le nombre de partitions

Les partitions sont l'**unité de parallélisme** :
- plus de partitions = plus de consommateurs peuvent lire en parallèle ;
- mais trop de partitions = plus de fichiers, plus de mémoire, des basculements plus lents.

Spark crée par défaut **une tâche par partition Kafka** à chaque micro-batch. Avec 3 partitions, chaque requête lit Kafka avec 3 tâches en parallèle. (L'option `minPartitions` permet à Spark de découper davantage si besoin.)

On peut augmenter le nombre de partitions d'un topic, mais **pas le diminuer**, et l'augmenter change la partition de certaines clés : il vaut mieux le dimensionner dès le départ.

#### Producteurs : `acks` et idempotence

Le **producteur** envoie les messages. Deux réglages décident de la fiabilité :

| Réglage | Valeurs | Effet |
|---|---|---|
| `acks` | `0` | n'attend aucune confirmation : rapide, mais peut perdre des messages |
| | `1` | attend que le leader de la partition ait écrit |
| | `all` | attend que toutes les copies synchronisées aient écrit : **le plus sûr** |
| `enable.idempotence` | `true` | Kafka élimine les doublons créés par les nouvelles tentatives du producteur |

Le projet utilise `acks="all"` et l'idempotence, aussi bien dans le simulateur que dans Spark pour publier les alertes :

```python
# producer/producer.py
producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", linger_ms=20, enable_idempotence=True)
```

`linger_ms=20` : le producteur attend jusqu'à 20 ms pour regrouper plusieurs messages dans un même envoi. Un peu de latence en plus, beaucoup moins de requêtes réseau.

#### Consommateurs et groupes de consommateurs

Un **groupe de consommateurs** est un ensemble de programmes qui se partagent la lecture d'un topic : **chaque partition est lue par un seul membre du groupe**. Si un membre tombe, ses partitions sont redistribuées aux autres (*rééquilibrage*). Le groupe enregistre sa progression (les offsets) dans un topic interne de Kafka.

> **Particularité de Spark à connaître** : Structured Streaming **ne s'appuie pas** sur les offsets enregistrés par le groupe de consommateurs. Il note lui-même les offsets de chaque micro-batch **dans son checkpoint**. C'est ce qui lui permet de les associer exactement à ses écritures, et donc de garantir l'exactly-once. Conséquence : pour savoir où en est une requête Spark, on regarde son checkpoint (ou ses métriques), pas les outils de groupe de Kafka.

#### Rétention et compactage

Kafka garde les messages selon une **politique de nettoyage** :

| Politique | Principe | Usage |
|---|---|---|
| `delete` (par défaut) | supprime les segments plus vieux qu'une durée ou au-delà d'une taille | flux d'événements (ici : **6 heures**) |
| `compact` | ne garde que **le dernier message de chaque clé** | état courant d'une entité (dernier profil client, dernière position…) |

**Choix du projet** : 6 heures suffisent, car l'historique complet est dans la table bronze. Kafka n'est qu'un **tampon**. Règle de dimensionnement : la rétention doit être **plus longue que la plus longue panne qu'on veut pouvoir rattraper**.

#### Réplication : leader, suiveurs, ISR

En production, chaque partition est **copiée sur plusieurs brokers** (facteur de réplication, généralement 3) :
- un **leader** reçoit les écritures et les lectures ;
- des **suiveurs** (*followers*) recopient le leader ;
- l'**ISR** (*in-sync replicas*) est la liste des copies à jour. Si le leader tombe, une copie de l'ISR devient leader.

Le réglage `min.insync.replicas = 2` avec `acks=all` garantit qu'un message confirmé est écrit sur au moins 2 machines.

**Dans le projet** : un seul broker, facteur de réplication 1. C'est suffisant pour une démonstration, mais **une panne de ce broker arrêterait tout**. En production : au moins 3 brokers.

#### KRaft : Kafka sans ZooKeeper

Historiquement, Kafka avait besoin d'un second système, **ZooKeeper**, pour stocker ses métadonnées (liste des brokers, des topics, des leaders). Le mode **KRaft** intègre cette fonction dans Kafka lui-même (des brokers jouent le rôle de *contrôleurs*). C'est plus simple à exploiter. Depuis **Kafka 4.0** (2025), ZooKeeper n'est plus pris en charge.

Le projet utilise Kafka 3.8 en mode KRaft : un seul nœud est à la fois broker et contrôleur (`KAFKA_PROCESS_ROLES: broker,controller`).

### 4.4 L'écosystème Kafka

| Outil | Rôle |
|---|---|
| **Kafka Connect** | connecteurs prêts à l'emploi pour copier des données entre Kafka et des bases, S3, Elasticsearch… sans code |
| **Debezium** | capture les modifications d'une base de données (*CDC*) et les publie dans Kafka |
| **Schema Registry** | stocke les schémas (Avro, Protobuf, JSON Schema) et refuse les messages incompatibles |
| **Kafka Streams** | bibliothèque Java pour traiter des flux Kafka dans une application |
| **ksqlDB** | du SQL en continu sur des topics Kafka |
| **MirrorMaker** | réplique des topics entre deux clusters (autre région, autre cloud) |

Le projet n'utilise pas de Schema Registry : le schéma est déclaré dans le code Spark (`POSITION_JSON`). En production, un registre de schémas évite qu'un changement côté camions ne casse silencieusement le pipeline.

### 4.5 Commandes utiles pour explorer Kafka dans le projet

```bash
# lister les topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# décrire un topic : partitions, leader, réplicas
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic positions

# lire 5 messages depuis le début
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic positions --from-beginning --max-messages 5 --property print.key=true

# lire les alertes publiées par Spark
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic alertes-flotte --from-beginning --max-messages 5
```

(Sous Git Bash sous Windows, préfixer par `MSYS_NO_PATHCONV=1` pour que les chemins `/opt/...` ne soient pas convertis.)

### 4.6 Avantages et inconvénients de Kafka

**Avantages**
- **Débit énorme** (des millions de messages par seconde sur un cluster) grâce à l'écriture séquentielle sur disque.
- **Rétention et rejeu** : on peut relire le passé, recalculer, ajouter un consommateur tardif.
- **Découplage** : producteurs et consommateurs évoluent indépendamment.
- **Ordre garanti par clé** et **durabilité** par réplication.
- **Écosystème immense** : connecteurs, Spark, Flink, tous les langages, services gérés.

**Inconvénients**
- **Exploitation exigeante** : dimensionnement des partitions, réplication, supervision, mises à jour.
- **Pas de requêtes** : on ne peut pas demander « tous les messages du camion X » ; il faut lire le flux.
- **Ordre global impossible** entre partitions.
- **Surdimensionné** pour de petits besoins (quelques messages par minute).
- **Pas de priorités ni de routage complexe** comme dans une file de messages classique.

### 4.7 Kafka et ses alternatives

| Outil | Modèle | Points forts | Limites |
|---|---|---|---|
| **Apache Kafka** | journal distribué | débit, rétention, rejeu, écosystème | exploitation exigeante |
| **RabbitMQ** | file de messages | routage riche, priorités, accusés par message | pas fait pour garder et rejouer un historique |
| **Apache Pulsar** | journal, stockage séparé (BookKeeper) | multi-tenant, stockage à plusieurs niveaux | écosystème plus petit, plus complexe |
| **Redpanda** | compatible avec l'API Kafka, écrit en C++ | plus simple à exploiter, faible latence | communauté plus jeune |
| **AWS Kinesis / Google Pub/Sub / Azure Event Hubs** | services gérés | rien à installer, paiement à l'usage | liés à un cloud, coût à volume élevé |
| **Confluent Cloud / Amazon MSK** | Kafka géré | Kafka sans l'exploitation | coût |

**Quand choisir Kafka ?** Dès qu'on a un flux continu d'événements, plusieurs consommateurs, et un besoin de rejeu ou de durabilité. Pour envoyer quelques tâches à des « ouvriers » (envoi d'e-mails, génération de PDF), une file comme RabbitMQ est plus adaptée.

---

## 5. Spark : le moteur de calcul distribué

### 5.1 C'est quoi, Spark ?

**Apache Spark** est un moteur de calcul **distribué** : il découpe un gros travail en petits morceaux et les exécute **en parallèle** sur plusieurs cœurs ou plusieurs machines.

> **Analogie : la cuisine d'un grand restaurant.** Un chef (le **driver**) reçoit la commande : « 500 repas ». Il ne cuisine pas lui-même. Il découpe le travail en tâches (« éplucher 50 kg de pommes de terre », « griller 500 steaks ») et les distribue à ses cuisiniers (les **executors**). Chaque cuisinier travaille sur sa part. Le chef assemble le résultat.

Un peu d'histoire, utile en entretien :
- **2004** : Google publie **MapReduce**. Hadoop en est la version libre. Problème : entre chaque étape, tout est écrit sur disque, c'est lent.
- **2009** : Spark naît à l'université de Berkeley (AMPLab). Son idée : **garder les données en mémoire** entre les étapes. Résultat : jusqu'à 100 fois plus rapide que MapReduce sur certains calculs itératifs.
- **2013-2014** : Spark devient un projet de la fondation Apache. Ses créateurs fondent Databricks.
- **2016-2017** : arrivée des **DataFrames** optimisés et de **Structured Streaming**.
- **Aujourd'hui** : Spark est le standard du traitement de données à grande échelle (versions 3.5 et 4.x).

Spark sait faire :
- du **SQL** et des **DataFrames** (Spark SQL) ;
- du **streaming** (Structured Streaming) ;
- du **machine learning** (MLlib) ;
- du **calcul sur graphes** (GraphX).

On l'utilise en **Python (PySpark)**, Scala, Java, SQL ou R. **Ce projet utilise PySpark.**

### 5.2 L'architecture de Spark

```mermaid
flowchart TB
    subgraph DRIVER["Driver (le chef)"]
        APP["Votre programme<br/>(main.py)"]
        PLAN["Optimiseur Catalyst<br/>construit le plan"]
        SCHED["Ordonnanceur<br/>découpe en tâches"]
    end
    CM["Gestionnaire de cluster<br/>(local, standalone, YARN, Kubernetes)"]
    subgraph E1["Executor 1"]
        T1["tâche"]
        T2["tâche"]
    end
    subgraph E2["Executor 2"]
        T3["tâche"]
        T4["tâche"]
    end
    APP --> PLAN --> SCHED
    SCHED <--> CM
    SCHED --> T1 & T2 & T3 & T4
```

| Composant | Rôle |
|---|---|
| **Driver** | exécute votre programme, construit le plan, distribue les tâches, collecte les résultats |
| **Executor** | processus qui exécute les tâches et garde des données en mémoire |
| **Gestionnaire de cluster** | attribue les machines et les cœurs (local, standalone, YARN, Kubernetes, Databricks) |
| **Cœur / slot** | une tâche s'exécute sur un cœur à la fois |

**Dans ce projet**, Spark tourne en **mode local** (`local[6]`) : le driver et les executors sont dans le même processus, avec 6 cœurs. C'est parfait pour apprendre et pour une démonstration. En production, on passe à un cluster sans changer le code : c'est l'un des grands atouts de Spark.

### 5.3 Job, stage, tâche : comment Spark découpe le travail

- Une **action** (écrire un résultat, compter, collecter) déclenche un **job**.
- Un job est découpé en **stages** (étapes), séparés par les **shuffles** (voir 5.5).
- Chaque stage est découpé en **tâches**, une par **partition** de données.

```mermaid
flowchart LR
    J["Job<br/>(déclenché par une action)"] --> S1["Stage 1<br/>lire + filtrer"]
    S1 -->|"shuffle<br/>(redistribution)"| S2["Stage 2<br/>regrouper par camion"]
    S1 --- T1["tâche p0"] & T2["tâche p1"] & T3["tâche p2"]
    S2 --- T4["tâche p0"] & T5["tâche p1"] & T6["tâche p2"]
```

### 5.4 L'évaluation paresseuse (*lazy evaluation*)

En Spark, quand vous écrivez :

```python
df = spark.read.parquet("positions")
rapides = df.where("vitesse_kmh > 100").select("camion_id", "vitesse_kmh")
```

**rien n'est calculé**. Spark note seulement la recette. Le calcul ne démarre qu'à une **action** (`count()`, `write`, `collect()`…).

> **Analogie : la liste de courses.** Vous écrivez toute la liste avant de partir. Ainsi, vous pouvez réorganiser votre trajet dans le magasin : un seul passage au rayon frais au lieu de trois.

Cela permet à l'optimiseur **Catalyst** de réorganiser le plan : par exemple appliquer le filtre **avant** de lire toutes les colonnes (*predicate pushdown*), ou ne lire que les colonnes utiles (*column pruning*).

**Piège classique** : chaque action relance tout le calcul depuis le début. Dans ce projet, on a trouvé ce bug : les alertes étaient calculées une fois pour `collect()`, puis **une seconde fois** pour l'écriture Delta (voir partie 11). Solution : réutiliser le résultat déjà calculé, ou le mettre en cache (`persist()`).

### 5.5 Partitions et shuffle : la clé des performances

- Les données sont découpées en **partitions**. Une partition = une tâche = un cœur.
- Un **shuffle** est une redistribution des données entre les partitions, nécessaire quand on **regroupe** (`groupBy`), **joint** (`join`) ou **dédoublonne**. Exemple : pour compter les relevés par camion, il faut rassembler tous les messages d'un même camion au même endroit.

> **Analogie : le tri postal.** Chaque facteur a ramassé du courrier en vrac dans son quartier. Pour distribuer par rue, il faut d'abord tout rapporter au centre de tri et redistribuer : c'est le shuffle. C'est l'opération la plus coûteuse (réseau, disque).

À retenir :
- `spark.sql.shuffle.partitions` fixe le nombre de partitions après un shuffle (200 par défaut). Pour un petit volume, 200 est beaucoup trop : ici, on utilise **3**.
- Trop peu de partitions : pas assez de parallélisme. Trop : trop de petites tâches, trop de surcoût.
- **Déséquilibre** (*skew*) : si un camion envoie 90 % des messages, une seule tâche fait tout le travail. Solutions : AQE (voir 5.7), « saler » la clé, broadcast.
- **Broadcast join** : pour joindre une grosse table avec une petite (ici, les 6 corridors), on envoie la petite à tous les executors au lieu de faire un shuffle. Le projet l'utilise : `F.broadcast(routes)`.

### 5.6 Les trois API de Spark

| API | Description | Quand l'utiliser |
|---|---|---|
| **RDD** | l'API d'origine, bas niveau, collections d'objets | rarement aujourd'hui |
| **DataFrame / Dataset** | tables avec colonnes et schéma, optimisées par Catalyst | **presque toujours** |
| **Spark SQL** | du SQL standard sur les DataFrames | quand le SQL est plus lisible |

Le DataFrame et le SQL produisent **le même plan optimisé**. Exemple du projet : l'entretien du lac utilise du SQL (`DELETE`, `OPTIMIZE`, `VACUUM`), les règles utilisent l'API DataFrame.

### 5.7 Ce qui rend Spark rapide

- **Catalyst** : l'optimiseur qui réécrit votre plan (filtres poussés vers la source, colonnes inutiles supprimées, choix du type de jointure).
- **Tungsten** : gestion efficace de la mémoire et génération de code compilé (*whole-stage codegen*).
- **AQE** (*Adaptive Query Execution*, actif par défaut depuis Spark 3.2) : ajuste le plan **pendant** l'exécution (fusion de petites partitions, gestion du déséquilibre, passage en broadcast). Note : AQE ne s'applique pas aux requêtes de streaming avec état.
- **Mémoire** : garder en mémoire les données réutilisées (`cache`, `persist`).

### 5.8 PySpark : Python et la JVM

Spark est écrit en Scala et tourne dans la **JVM** (machine virtuelle Java). PySpark est une façade Python : votre code Python **décrit** le calcul, mais l'exécution se fait dans la JVM, donc vite.

**Attention aux UDF Python** (fonctions écrites en Python et appliquées ligne par ligne) : les données doivent alors passer de la JVM à Python et revenir, ce qui est lent. Ordre de préférence :
1. **fonctions natives** de Spark (`F.when`, `F.sum`, `F.window`…) : les plus rapides ;
2. **UDF pandas** (vectorisées, via **Apache Arrow**) : des colonnes entières passent d'un coup ;
3. **UDF Python** classiques : à éviter.

Le projet utilise une **UDF pandas** pour calculer la distance d'un camion à son corridor, parce que ce calcul géométrique n'existe pas en fonction native :

```python
@F.pandas_udf(DoubleType())
def _ecart_km(route_id: pd.Series, lat: pd.Series, lon: pd.Series) -> pd.Series:
    return pd.Series(distance_route_km(route_id.to_numpy(), lat.to_numpy(), lon.to_numpy()))
```

### 5.9 La mémoire du driver et des executors

Une grande partie des problèmes Spark en production sont des problèmes de mémoire :
- **`OutOfMemoryError`** : un `collect()` qui ramène trop de lignes au driver, un état de streaming trop gros, une partition énorme.
- **Ramasse-miettes** (*garbage collector*, GC) : quand la mémoire Java est presque pleine, la JVM passe son temps à faire le ménage au lieu de calculer.

Cas réel du projet : le driver avait 1,4 Go et en utilisait 1,33 Go. Trois threads du ramasse-miettes tournaient en permanence. En passant à 1,8 Go, les micro-batchs sont devenus beaucoup plus rapides.

**Règle** : `collect()` uniquement sur de **petits** résultats (ici, quelques alertes par micro-batch, jamais toutes les positions).

### 5.10 Avantages et inconvénients de Spark

**Avantages**
- **Une seule technologie** pour le batch, le streaming, le SQL et le machine learning.
- **Passe à l'échelle** : du portable au cluster de milliers de machines, avec le même code.
- **API de haut niveau** (DataFrame, SQL) et optimiseur puissant.
- **Écosystème immense** : connecteurs vers presque tout (Kafka, S3, JDBC, Delta, Iceberg…), Databricks, EMR, Dataproc, Synapse, Fabric.
- **Python de première classe** avec PySpark : accessible aux data scientists.
- **Tolérance aux pannes** intégrée (recalcul des partitions perdues, checkpoints).
- **Très demandé** sur le marché de l'emploi.

**Inconvénients**
- **Lourd pour les petits volumes** : démarrer une JVM et un moteur distribué pour 100 Mo de données est disproportionné (pandas, Polars ou DuckDB font mieux).
- **Gourmand en mémoire** et réglages nombreux (mémoire, partitions, GC).
- **Streaming en micro-batch** : latence typique de la seconde à quelques dizaines de secondes, moins bonne que Flink (millisecondes).
- **Courbe d'apprentissage** : comprendre le shuffle, les partitions et le plan d'exécution demande du temps.
- **Débogage** parfois difficile : erreurs Java longues, exécution distribuée.
- **Coût** des clusters s'ils sont mal dimensionnés.

---

## 6. Structured Streaming : Spark en temps réel

### 6.1 L'idée géniale : la table infinie

Structured Streaming voit un flux comme **une table à laquelle on ajoute des lignes en continu**. Vous écrivez la même requête qu'en batch, Spark se charge de la calculer **au fur et à mesure**.

> **Analogie : le livre de comptes.** Au lieu de recompter toute la caisse à chaque nouvelle vente, le caissier ajoute la vente au total de la veille. Spark fait pareil : il garde un **état** (le total courant) et le met à jour avec les nouvelles lignes.

```mermaid
flowchart LR
    subgraph FLUX["Flux Kafka"]
        M1["msg"] --> M2["msg"] --> M3["msg"] --> M4["…"]
    end
    FLUX --> TI["Table d'entrée<br/>« infinie »<br/>(lignes ajoutées en continu)"]
    TI --> Q["Votre requête<br/>(DataFrame / SQL)"]
    Q --> TR["Table de résultat<br/>mise à jour"]
    TR --> SINK["Sortie<br/>(Delta, PostgreSQL, Kafka…)"]
```

### 6.2 Le micro-batch

Par défaut, Structured Streaming fonctionne en **micro-batchs** : toutes les N secondes (le *trigger*), il prend les nouveaux messages, les traite comme un petit batch, écrit le résultat, et recommence.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant S as Spark (une requête)
    participant C as Checkpoint
    participant D as Sortie (Delta)
    loop toutes les 2 s (trigger)
        S->>K: quels sont les nouveaux offsets ?
        S->>C: note l'intervalle d'offsets à traiter
        S->>K: lit les messages de cet intervalle
        S->>S: calcule (filtres, agrégations, état)
        S->>D: écrit le résultat
        S->>C: valide le micro-batch
    end
```

Dans le projet : `TRIGGER = "2 seconds"`. Si un micro-batch dure plus de 2 s, le suivant démarre dès qu'il se termine.

| Mode de déclenchement | Comportement |
|---|---|
| `processingTime="2 seconds"` | un micro-batch toutes les 2 s (utilisé ici) |
| `availableNow=True` | traite tout ce qui est disponible puis s'arrête : idéal pour du « streaming planifié » |
| `continuous` (expérimental) | traitement continu, latence ~1 ms, très limité |

> Les versions récentes de Spark (4.x) travaillent sur un mode « temps réel » à faible latence pour Structured Streaming. Vérifiez la documentation de votre version avant de compter dessus.

### 6.3 Sources et sorties

| Sources (lecture) | Sorties (*sinks*, écriture) |
|---|---|
| Kafka (utilisé ici) | Delta Lake (utilisé ici) |
| Delta Lake en flux (utilisé ici) | Kafka |
| fichiers arrivant dans un dossier | `foreachBatch` : n'importe quoi (PostgreSQL ici) |
| socket, *rate* (pour les tests) | console, mémoire (pour les tests) |

Exemple réel, la lecture de Kafka (`spark/app/pipeline.py`) :

```python
def _kafka(spark: SparkSession, topics: str, depart: str = "earliest") -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topics)
            .option("startingOffsets", depart)        # au tout premier démarrage : depuis le début
            .option("maxOffsetsPerTrigger", 50000)    # au plus 50 000 messages par micro-batch
            .load())
```

`maxOffsetsPerTrigger` est important : après une panne d'une heure, Spark rattrape le retard par paquets de taille raisonnable, au lieu d'essayer d'avaler 270 000 messages d'un coup.

### 6.4 Les modes de sortie

| Mode | Ce qui est écrit à chaque micro-batch | Usage |
|---|---|---|
| `append` | seulement les **nouvelles** lignes définitives | archives, alertes définitives |
| `update` | les lignes **modifiées** depuis le dernier micro-batch | compteurs qui évoluent |
| `complete` | **toute** la table de résultat | petits agrégats uniquement |

Le projet utilise `update` pour les fenêtres : l'alerte d'excès de vitesse part **dès que le seuil est atteint**, sans attendre la fin de la minute.

### 6.5 Les fenêtres de temps

Pour « au moins 15 relevés au-dessus de 100 km/h en 1 minute », on regroupe les messages par **fenêtre** de temps.

| Fenêtre | Principe | Exemple |
|---|---|---|
| **Fixe** (*tumbling*) | des tranches qui se suivent sans se chevaucher | 12:00-12:01, 12:01-12:02 |
| **Glissante** (*sliding*) | des tranches qui se chevauchent | 1 min toutes les 10 s |
| **Session** | se ferme après une période d'inactivité | une « session » de conduite |

Le code réel de la règle des fenêtres :

```python
agg = (_positions(spark)                                     # positions propres, watermark de 20 s
       .groupBy(F.window("event_time", "1 minute"), "camion_id")
       .agg(F.count("*").alias("n"),
            F.sum(F.when(F.col("vitesse_kmh") > 100, 1).otherwise(0)).alias("n_exces"),
            F.max("vitesse_kmh").alias("v_max"),
            F.sum(F.when(F.col("temp_moteur_c") > 105, 1).otherwise(0)).alias("n_chaud"),
            # premier relevé − dernier relevé de la fenêtre : une baisse de carburant
            (F.min_by("carburant_pct", "event_time") - F.max_by("carburant_pct", "event_time")).alias("baisse_carburant")))
```

Une seule agrégation sert à **trois règles** : excès de vitesse, surchauffe et siphonnage. C'est plus efficace que trois requêtes.

### 6.6 Le watermark : savoir quand oublier

C'est **la** notion du streaming à maîtriser.

**Le problème** : un message peut arriver en retard. Pour la fenêtre 12:00-12:01, Spark doit-il attendre indéfiniment d'éventuels retardataires ? Si oui, il doit garder toutes les fenêtres en mémoire pour toujours, et la mémoire explose.

**La solution, le watermark** : « je tolère un retard de X secondes ».

> **Analogie : l'heure de fermeture des portes à l'examen.** L'examen commence à 8 h. On accepte les retardataires jusqu'à 8 h 20. Après, la porte est fermée : les copies sont ramassées, la salle est libérée.

**Le calcul** : watermark = plus grand temps d'événement vu − tolérance.

```mermaid
flowchart LR
    A["Plus grand temps d'événement vu<br/>12:05:30"] --> B["− tolérance 20 s"] --> C["Watermark = 12:05:10"]
    C --> D["Un message daté de 12:04:50<br/>arrive maintenant"]
    D --> E["Plus vieux que le watermark :<br/>écarté des calculs<br/>(mais gardé en bronze)"]
    C --> F["Fenêtre 12:04-12:05<br/>terminée avant le watermark :<br/>Spark libère sa mémoire"]
```

Les watermarks du projet :

| Requête | Tolérance | Pourquoi |
|---|---|---|
| Dédoublonnage silver | 1 min | un doublon peut arriver plusieurs secondes après l'original |
| Fenêtres (vitesse, surchauffe, siphonnage, KPI, arrêt) | 20 s | le simulateur retarde certains messages de 3 s au plus |
| Corridor, livraison (jointures) | 1 min | garder assez de positions pour couvrir le désordre |

**Le compromis** : une tolérance plus grande accepte plus de retardataires, mais augmente la mémoire et la latence des résultats définitifs.

Le test de bout en bout vérifie qu'un message envoyé avec **3 minutes de retard** est bien écarté par le watermark, tout en restant présent dans bronze.

### 6.7 Les opérations avec état

L'**état** est ce que Spark doit retenir entre deux micro-batchs. Le projet en utilise quatre sortes :

| Opération | État retenu | Règle du projet |
|---|---|---|
| **Agrégation fenêtrée** | les compteurs de chaque fenêtre ouverte | vitesse, surchauffe, siphonnage, KPI |
| **Dédoublonnage** `dropDuplicatesWithinWatermark` | les `msg_id` déjà vus pendant la tolérance | silver |
| **État arbitraire** `applyInPandasWithState` | ce que vous voulez, par clé | arrêt prolongé |
| **Jointure flux / flux** | les lignes des deux flux, pendant la tolérance | livraison suspecte |

#### Le dédoublonnage

```python
# Watermark d'1 min : un doublon arrivé dans la minute est écarté
deduped = prepared.withWatermark("t", "1 minute").dropDuplicatesWithinWatermark(["cle"])
```

Spark retient les identifiants vus pendant 1 minute, puis les oublie. L'état reste donc **borné**.

#### L'état arbitraire : la règle « arrêt prolongé »

Aucune fonction toute faite ne dit « arrêté depuis plus de 2 minutes hors d'une ville ». On écrit donc sa propre logique, avec un état par camion : « depuis quand est-il arrêté ? ».

```python
def _arret_state(key, pdfs, state):
    if state.hasTimedOut:                        # camion silencieux depuis longtemps : on libère son état
        state.remove()
        return
    debut, alerte = state.get if state.exists else (None, False)
    # … pour chaque relevé : si le camion roule ou est en ville, on remet à zéro ;
    # sinon, s'il est arrêté depuis plus de ARRET_S secondes, on lève l'alerte (une seule fois)
    state.update((debut, alerte))
    state.setTimeoutTimestamp(max(state.getCurrentWatermarkMs(), 0) + 10 * 60 * 1000)
```

Notez le **délai d'expiration** (*timeout*) : un camion qui n'envoie plus rien depuis 10 minutes voit son état supprimé. Sans cela, l'état grossirait sans fin.

> En Spark 4, une nouvelle API, `transformWithState`, remplace avantageusement `applyInPandasWithState` (plusieurs variables d'état, minuteries, durée de vie par variable).

#### La jointure flux / flux : la règle « livraison suspecte »

On joint deux flux : les **confirmations de livraison** et les **positions**. Pour chaque confirmation, on regarde où était le camion **dans les 10 secondes qui suivent**.

```python
joined = liv.join(pos, F.expr(
    "camion_id = p_camion AND p_time BETWEEN event_time AND event_time + INTERVAL 10 SECONDS"))
```

La **borne de temps** est obligatoire : elle dit à Spark combien de temps garder chaque ligne en attente d'un partenaire. Sans elle, l'état grandirait à l'infini.

> **Un bug réel corrigé** : la première version regardait aussi les positions **avant** la confirmation. Or, juste avant de livrer, le camion roule encore vers la destination : on obtenait de fausses alertes. Une règle métier se teste toujours avec des scénarios réalistes.

#### La jointure flux / table statique : la règle « sortie de corridor »

```python
alerts = (_positions(spark, "1 minute")
          .join(F.broadcast(routes), "route_id")           # les 6 corridors : une petite table
          .withColumn("ecart_km", _ecart_km("route_id", "lat", "lon"))
          .where(F.col("ecart_km") > F.col("ecart_max_km")))
```

La table des corridors est petite et ne change pas : on la **diffuse** (broadcast) à tous les executors.

### 6.8 Le checkpoint : la mémoire de secours

Chaque requête de streaming a un **checkpoint** : un dossier où Spark écrit :
- les **offsets** de chaque micro-batch (ce qui a été lu) ;
- les **validations** (ce qui a été écrit avec succès) ;
- l'**état** (compteurs des fenêtres, identifiants déjà vus…).

> **Analogie : le marque-page et le carnet de notes.** Si vous vous endormez en lisant, le marque-page vous dit où reprendre, et le carnet contient vos calculs en cours.

Après un arrêt brutal, Spark relit le checkpoint et **reprend exactement au dernier micro-batch validé**. Le test de panne du projet le prouve : on tue Spark en plein travail, on le relance, et on vérifie qu'aucun message n'est perdu ni compté deux fois (6/6 contrôles réussis).

**Règles importantes sur les checkpoints :**
- **un checkpoint par requête**, jamais partagé ;
- si vous changez la **source** d'une requête (par exemple Delta → Kafka) ou la **structure de son état**, l'ancien checkpoint n'est plus compatible : il faut repartir d'un nouveau checkpoint. C'est arrivé deux fois dans ce projet ;
- en production, le checkpoint est sur un stockage fiable (S3, ADLS, HDFS), pas sur le disque d'une machine.

### 6.9 Le magasin d'état (*state store*)

L'état vit dans un **magasin d'état** :

| Magasin | Principe | Quand |
|---|---|---|
| **HDFS** (par défaut) | en mémoire Java, sauvegardé dans le checkpoint à chaque micro-batch | petit état (ici : 150 camions) |
| **RocksDB** | base clé-valeur sur disque local, hors de la mémoire Java | gros état (millions de clés) |

Le projet utilisait RocksDB au départ, mais Spark 3.5.3 a produit des erreurs d'assertion dans cette configuration. L'état étant petit, le magasin par défaut suffit. **Leçon** : le « meilleur » choix sur le papier doit être validé en conditions réelles.

### 6.10 `foreachBatch` : écrire où l'on veut

`foreachBatch` donne accès à **chaque micro-batch comme un DataFrame batch normal**. On peut alors écrire dans plusieurs destinations, faire un `MERGE`, appeler une base de données…

```python
def _alert_writer(name: str):
    def write(df: DataFrame, batch_id: int) -> None:
        sinks.ecrire_alertes(df, batch_id, f"gold-{name}", GOLD_ALERTES)
    return write
```

**Attention** : Spark peut **rejouer** un micro-batch après une panne. Votre fonction doit donc être **idempotente** (partie 10).

### 6.11 Observer une requête : le `StreamingQueryListener`

Un pipeline qu'on ne mesure pas est un pipeline qu'on ne peut pas améliorer. Le projet enregistre, pour chaque micro-batch de chaque requête :
- la **durée** et sa décomposition (`addBatch` = écriture, `queryPlanning`, `latestOffset`…) ;
- le nombre de **lignes** reçues ;
- le **watermark** ;
- la taille de l'**état** ;
- les lignes **écartées** (retard, doublons).

Ces mesures sont dans la table PostgreSQL `progression` et affichées dans l'onglet « Pipeline Spark » du tableau de bord. C'est grâce à elles qu'on a divisé la latence par 4 (partie 11).

**Piège de lecture** découvert dans le projet : pour une requête qui lit une table Delta écrite par paquets, le « débit d'entrée » instantané d'un micro-batch est trompeur (le paquet semble arrivé « en 2 secondes »). Le bon indicateur est le **débit sur une période** (lignes reçues sur 5 min ÷ durée) et la **fraîcheur** des données (âge du watermark moins la tolérance).

---

## 7. Delta Lake : un lac de données fiable

### 7.1 Le problème des lacs de données classiques

Un **lac de données** (*data lake*), c'est un grand espace de fichiers (Parquet, CSV, JSON) sur un disque ou un stockage objet (S3, ADLS, GCS). C'est bon marché et ça stocke tout. Mais un dossier de fichiers Parquet n'a **aucune garantie** :
- si un programme plante pendant l'écriture, il laisse des fichiers à moitié écrits ;
- deux programmes qui écrivent en même temps peuvent se marcher dessus ;
- impossible de modifier ou supprimer une ligne proprement ;
- impossible de savoir quelle était la table hier.

### 7.2 La solution : le journal des transactions

**Delta Lake** ajoute à côté des fichiers Parquet un dossier `_delta_log` : un **journal** qui liste, version par version, les fichiers qui composent la table.

> **Analogie : le registre du notaire.** Les fichiers Parquet sont des documents dans des cartons. Le registre dit officiellement quels documents font partie du dossier, version après version. Un document qui n'est pas inscrit au registre n'existe pas, même s'il est dans un carton.

```mermaid
flowchart LR
    subgraph TABLE["Table Delta « silver/positions »"]
        LOG["_delta_log/<br/>000.json : ajout f1, f2<br/>001.json : ajout f3<br/>002.json : retrait f1, f2 · ajout f4 (OPTIMIZE)<br/>…<br/>010.checkpoint.parquet"]
        F1["f1.parquet"]
        F2["f2.parquet"]
        F3["f3.parquet"]
        F4["f4.parquet"]
    end
    R["Lecteur"] -->|"lit le journal,<br/>puis seulement les fichiers valides"| LOG
```

Ce que cela apporte :

| Fonction | Explication | Utilisé dans le projet |
|---|---|---|
| **Transactions ACID** | une écriture est complète ou n'existe pas | oui, à chaque micro-batch |
| **Écritures concurrentes** | plusieurs écrivains sans corruption | 4 règles écrivent dans `gold/alertes` |
| **Schéma imposé** | refuse une ligne qui ne respecte pas le schéma | oui |
| **MERGE, UPDATE, DELETE** | modifier des lignes | MERGE des alertes, DELETE de l'entretien |
| **Voyage dans le temps** | lire la table telle qu'elle était à la version N | possible (`versionAsOf`) |
| **Source et sortie de streaming** | lire une table Delta comme un flux | gold lit silver en flux |
| **Écriture idempotente** | `txnAppId` + `txnVersion` : une version déjà écrite est ignorée | oui (partie 10) |

### 7.3 L'entretien d'une table Delta

Le streaming écrit **un petit fichier par micro-batch** : des milliers de petits fichiers, ce qui ralentit les lectures. D'où trois commandes d'entretien :

| Commande | Rôle | Analogie |
|---|---|---|
| `OPTIMIZE` | regroupe les petits fichiers en gros fichiers | ranger les feuilles volantes dans des classeurs |
| `VACUUM` | efface physiquement les fichiers qui ne sont plus au registre | vider la corbeille |
| `DELETE` | retire des lignes (ici : les données de plus de 30 min) | archiver les vieux dossiers |

Le fil d'entretien du projet (`spark/app/maintenance.py`), toutes les 10 minutes :

```python
spark.sql(f"DELETE FROM delta.`{table}` WHERE {col} < current_timestamp() - INTERVAL {RETENTION_MIN} MINUTES")
spark.sql(f"OPTIMIZE delta.`{table}`")
spark.sql(f"VACUUM delta.`{table}` RETAIN {VACUUM_RETAIN_H} HOURS")
```

**Deux leçons réelles du projet :**
1. **Sans `VACUUM`, le disque se remplit.** Le compactage remplace les petits fichiers par des gros, mais les anciens restent sur le disque. Bronze pesait 1,6 Go pour 5 Mo de données utiles.
2. **Un `VACUUM` sans délai casse les lecteurs en retard.** Un `VACUUM RETAIN 0 HOURS` a effacé des fichiers que des requêtes arrêtées devaient encore lire. Au redémarrage : erreur « fichier introuvable », et il a fallu reconstruire silver et gold depuis bronze. D'où le délai d'1 h. (Delta impose 7 jours par défaut, pour cette raison.)

Les requêtes qui lisent bronze ou silver en flux utilisent l'option `skipChangeCommits`. Elle leur fait ignorer les commits qui réécrivent des fichiers existants (`DELETE`, `OPTIMIZE`), au lieu d'échouer.

### 7.4 Delta Lake et ses alternatives

| Format | Origine | Points forts |
|---|---|---|
| **Delta Lake** | Databricks (2019), fondation Linux | intégration Spark parfaite, très utilisé |
| **Apache Iceberg** | Netflix | indépendant des moteurs (Spark, Flink, Trino, Snowflake…), évolution de partition |
| **Apache Hudi** | Uber | mises à jour fréquentes, ingestion incrémentale |

Les trois résolvent le même problème (transactions sur un lac). Le marché converge vers l'interopérabilité (Delta UniForm, catalogues partagés).

---

## 8. Les autres technologies du projet

Spark, Structured Streaming, Delta Lake et Kafka sont le cœur du projet. Autour d'eux, d'autres technologies jouent un rôle précis. Chacune est présentée ici de la même façon : **ce que c'est, son rôle dans le projet, les notions clés, ses avantages et inconvénients, ses alternatives.**

### 8.1 PostgreSQL : la vitrine des données

#### C'est quoi ?
**PostgreSQL** est une base de données **relationnelle** libre : des tables avec des colonnes typées, interrogées en **SQL**, avec des transactions fiables. Créée à l'université de Berkeley dans les années 1980, c'est aujourd'hui l'une des bases les plus utilisées au monde. Le projet utilise la version 16.

#### Son rôle dans le projet : la couche de service
Le lac Delta est fait pour **l'analyse de gros volumes**. Le tableau de bord, lui, a besoin de **petites requêtes très rapides, très fréquentes** (« les 60 dernières alertes », « la position des 150 camions », toutes les 3 secondes).

> **Analogie : l'entrepôt et la vitrine.** Le lac est l'entrepôt : immense, bon marché, mais on n'y sert pas les clients. PostgreSQL est la vitrine du magasin : petite, bien rangée, rapide pour le client.

Ses tables (`postgres/init.sql`) :

| Table | Contenu | Écrite par |
|---|---|---|
| `alertes` | les alertes, avec l'indicateur `publie` (outbox) | les 4 requêtes d'alerte |
| `positions` | la dernière position de chaque camion | `gold_positions` |
| `kpi_minute` | indicateurs par minute et par corridor | `gold_kpi` |
| `rejets` | les messages rejetés et leur motif | `silver_positions` |
| `progression` | les métriques de chaque micro-batch | le `StreamingQueryListener` |
| `traitement_alertes` | les acquittements des opérateurs | le tableau de bord |

#### Les notions SQL utilisées (à connaître)

| Notion | Exemple dans le projet | À quoi ça sert |
|---|---|---|
| **Clé primaire** | `alert_id TEXT PRIMARY KEY` | interdit les doublons, base de l'idempotence |
| **Upsert** | `INSERT … ON CONFLICT (camion_id) DO UPDATE` | insère ou met à jour en une seule opération |
| **Condition dans l'upsert** | `WHERE EXCLUDED.heure > positions.heure` | une position en retard ne fait pas reculer le camion |
| **Index** | `CREATE INDEX alertes_camion_idx ON alertes (regle, camion_id, heure_evenement)` | accélère la recherche des alertes d'un camion |
| **Index partiel** | `… ON alertes (detectee_le) WHERE NOT publie` | indexe seulement les alertes à publier : petit et rapide |
| **Verrou sans attente** | `SELECT … FOR UPDATE SKIP LOCKED` | deux requêtes Spark ne publient jamais la même alerte en même temps |
| **JSONB** | `progression.details` | stocke la décomposition des durées Spark sans figer le schéma |
| **Vue** | `latence_detection` | une requête enregistrée, réutilisable |
| **Percentiles** | `percentile_cont(0.5) WITHIN GROUP (ORDER BY …)` | médiane (p50) et p95 de la latence |

#### Avantages et inconvénients
**Avantages** : fiable (ACID), SQL complet, index variés, JSON natif, extensions (PostGIS pour la géographie, TimescaleDB pour les séries temporelles), gratuit, connu de tous.

**Inconvénients** : une seule machine pour les écritures (passage à l'échelle horizontal difficile), pas fait pour analyser des milliards de lignes, nécessite un entretien (`VACUUM` PostgreSQL, index, sauvegardes).

#### Alternatives
| Besoin | Alternative |
|---|---|
| autre base relationnelle | MySQL, MariaDB, SQL Server, Oracle |
| lecture ultra-rapide de valeurs simples | Redis (utilisé dans le projet Flink pour les référentiels) |
| analytique temps réel sur gros volumes | ClickHouse, Apache Druid, Apache Pinot |
| séries temporelles | TimescaleDB, InfluxDB |
| recherche plein texte | Elasticsearch, OpenSearch |
| géographie avancée | PostgreSQL + **PostGIS** (calculs de distance, zones) |

> **Piste d'amélioration** : avec PostGIS, la règle « sortie de corridor » pourrait être calculée avec des fonctions géographiques natives (`ST_Distance` sur une ligne), y compris pour l'affichage.

### 8.2 Docker et Docker Compose : tout lancer d'une commande

#### C'est quoi ?
> **Analogie : les conteneurs maritimes.** Avant les conteneurs, chaque marchandise était chargée différemment, à la main. Le conteneur standard se charge sur n'importe quel bateau, train ou camion. Docker fait la même chose pour les logiciels.

- Une **image Docker** est un paquet qui contient un programme **et tout ce dont il a besoin** : système de base, Python, Java, bibliothèques. Elle est construite à partir d'une recette, le **Dockerfile**.
- Un **conteneur** est une image en cours d'exécution, isolée des autres.
- **Docker Compose** décrit dans un fichier (`docker-compose.yml`) **plusieurs conteneurs et leurs liens**, et les démarre ensemble.

Résultat : `docker compose up -d --build` lance Kafka, PostgreSQL, Spark, le simulateur et le tableau de bord, **sur n'importe quelle machine**, sans rien installer d'autre que Docker. « Ça marche sur ma machine » devient « ça marche partout ».

#### Les notions clés, avec le projet

| Notion | Exemple dans le projet |
|---|---|
| **Dockerfile** | `spark/Dockerfile` : part de `python:3.11-slim-bookworm`, installe Java 17, PySpark et les connecteurs Kafka et Delta |
| **Couches** (*layers*) | chaque instruction du Dockerfile crée une couche mise en cache : changer le code ne réinstalle pas Java |
| **Volume nommé** | `donnees` (lac Delta et checkpoints), `pgdata` (base PostgreSQL) : les données survivent à la suppression des conteneurs |
| **Montage du code** | `./spark/app:/opt/pipeline/app:ro` : modifier le code puis redémarrer, sans reconstruire l'image |
| **Réseau interne** | les services se trouvent par leur nom : Spark se connecte à `kafka:9092` et `postgres:5432` |
| **Ports publiés** | `8095:8000` : le tableau de bord est accessible depuis le navigateur de la machine |
| **Contrôle de santé** | Kafka et PostgreSQL déclarent un `healthcheck` |
| **Dépendances** | `depends_on` avec `service_healthy` : Spark attend que Kafka et PostgreSQL soient prêts |
| **Profils** | le service `tests` n'est lancé que sur demande (`--profile test`) |
| **Politique de redémarrage** | `restart: unless-stopped` : Docker relance Spark s'il s'arrête sur erreur |

#### Avantages et inconvénients
**Avantages** : reproductible, isolé, démarrage en une commande, mêmes images du poste du développeur jusqu'à la production, base de Kubernetes.

**Inconvénients** : une couche de plus à comprendre (réseaux, volumes), images parfois lourdes (l'image Spark pèse 1,6 Go), performances disque et mémoire réduites sous Windows et macOS (Docker y tourne dans une machine virtuelle).

> **Leçon vécue sur ce projet** : sous Windows, Docker Desktop stocke tout dans un disque virtuel (`docker_data.vhdx`) qui **grossit mais ne rétrécit jamais seul**, et Windows agrandit son fichier d'échange quand la mémoire manque. Sur un disque presque plein, cela a plusieurs fois bloqué Docker. Avant d'accuser le code, regardez la machine : disque, mémoire, processeur.

#### Alternatives
**Podman** (compatible, sans démon), et pour la production **Kubernetes** (orchestration de conteneurs sur un cluster : redémarrage, mise à l'échelle, déploiements progressifs). Spark sait s'exécuter nativement sur Kubernetes.

### 8.3 Python et ses bibliothèques

**Python** est le langage de tout le projet (le pipeline Spark, le simulateur, les tests, le serveur du tableau de bord). C'est le langage le plus utilisé en data, grâce à sa lisibilité et à son écosystème.

| Bibliothèque | Version | Rôle dans le projet | À retenir |
|---|---|---|---|
| **PySpark** | 3.5.3 | piloter Spark depuis Python | le calcul tourne dans la JVM, Python le décrit |
| **pandas** | 2.2.3 | les UDF pandas et l'état de la règle « arrêt prolongé » | tableaux en mémoire, une seule machine |
| **NumPy** | 1.26 | calculs vectorisés (distances aux corridors dans `geo.py`) | calcul sur des colonnes entières, sans boucle Python |
| **PyArrow** | 17 | échange rapide des données entre la JVM et Python | format en colonnes partagé, sans copie ligne par ligne |
| **aiokafka** | 0.12 | le simulateur et les tests envoient vers Kafka | Kafka en **asynchrone** (`asyncio`) : des milliers d'envois sans bloquer |
| **confluent-kafka** | 2.6 | Spark publie les alertes (outbox) | s'appuie sur **librdkafka** (C), très rapide, producteur idempotent |
| **psycopg** | 3.2 | Spark, les tests et le tableau de bord parlent à PostgreSQL | le pilote PostgreSQL de référence en Python |
| **deltalake** (delta-rs) | 0.22 | les tests lisent les tables Delta **sans Spark** | bibliothèque en Rust : idéale pour lire un lac depuis un petit script |
| **FastAPI**, **Uvicorn** | 0.115, 0.32 | le serveur du tableau de bord | voir 8.4 |

> **Bon réflexe** : le projet fixe la **version exacte** de chaque bibliothèque (`requirements.txt`). Sans cela, une mise à jour automatique peut casser le projet du jour au lendemain.

### 8.4 FastAPI : le serveur du tableau de bord

#### C'est quoi ?
**FastAPI** est un framework Python pour créer des **API web** (des adresses qui renvoient des données en JSON). Il s'appuie sur les **annotations de type** de Python pour valider automatiquement les données et générer la documentation. **Uvicorn** est le serveur qui l'exécute (serveur *ASGI*, capable de gérer beaucoup de connexions simultanées).

#### Son rôle dans le projet
`dashboard/app.py` expose quelques adresses :

| Adresse | Renvoie |
|---|---|
| `GET /` | la page HTML du tableau de bord |
| `GET /api/flotte` | les 150 camions, les indicateurs, les graphiques |
| `GET /api/alertes?regle=…` | les dernières alertes, filtrables par règle |
| `POST /api/alertes/{id}/acquitter` | enregistre l'acquittement d'un opérateur |
| `GET /api/pipeline` | la santé des 9 requêtes Spark |
| `GET /api/reseau` | les villes et les corridors |

La validation est automatique grâce à **Pydantic** :

```python
class Acquittement(BaseModel):
    operateur: str = Field(min_length=1, max_length=60)
    commentaire: str | None = Field(default=None, max_length=500)
```

Un acquittement sans nom d'opérateur est refusé avant même d'atteindre la base. Et la documentation interactive est générée seule, à l'adresse `/docs`.

**Principe d'architecture** : le serveur **ne calcule rien**. Il lit ce que Spark a produit. Une règle métier n'existe ainsi qu'à un seul endroit.

#### Avantages et inconvénients
**Avantages** : très rapide à écrire, validation et documentation automatiques, performant, typé.
**Inconvénients** : pas de base de données ni d'interface d'administration intégrées (contrairement à Django), écosystème plus jeune.

#### Alternatives
**Flask** (plus minimaliste, plus ancien), **Django** (complet, avec administration), Node.js/Express, Spring Boot (Java). Pour un tableau de bord sans écrire de code web : **Grafana**, **Apache Superset**, **Metabase**, **Power BI**, **Streamlit**.

> **Choix à expliquer en entretien** : la page interroge l'API **toutes les 3 secondes** (*polling*). C'est simple et suffisant, car les données changent au rythme des micro-batchs. Pour du vrai temps réel, on utiliserait des **WebSockets** ou des **Server-Sent Events** : le serveur pousse les nouveautés dès qu'elles existent (c'est ce que fait le projet Flink, avec des WebSockets).

### 8.5 Leaflet et les fonds de carte : la carte en direct

#### C'est quoi ?
**Leaflet** est une bibliothèque JavaScript libre et légère pour afficher des **cartes interactives** dans une page web. Elle affiche un **fond de carte** fait de **tuiles** (petites images carrées de 256 pixels, chargées selon le zoom et la zone visible) et, par-dessus, des **couches** : points, lignes, polygones, fenêtres d'information.

#### Son rôle dans le projet
| Élément | Technique Leaflet |
|---|---|
| fond satellite | tuiles **Esri World Imagery** + couche des noms de lieux |
| fond « plan sombre » | tuiles **CARTO Dark Matter** (données OpenStreetMap) |
| corridors | `L.polyline` (deux traits superposés : un liseré sombre et un trait coloré) |
| camions | `L.circleMarker`, colorés selon leur état |
| fiche d'un camion | `bindPopup` |
| choix du fond | `L.control.layers` |

Les camions ne sautent pas d'une position à l'autre : entre deux relevés, la page **prolonge** leur trajectoire (vitesse estimée à partir des deux derniers relevés, plafonnée à 10 s), puis les fait **glisser** vers la position réelle à l'arrivée du relevé suivant.

#### Avantages et inconvénients
**Avantages** : très léger, simple, gratuit, des centaines d'extensions.
**Inconvénients** : rendu en images (*raster*) et en éléments de page, moins fluide au-delà de quelques milliers de points ; les fonds de carte viennent de services externes (conditions d'utilisation, connexion internet nécessaire).

#### Alternatives
**MapLibre GL** ou **Mapbox GL** (cartes vectorielles accélérées par la carte graphique, idéales pour des dizaines de milliers de véhicules), **Google Maps**, **deck.gl** et **Kepler.gl** (visualisation de très gros volumes géographiques).

### 8.6 Git et GitHub

**Git** enregistre l'historique de chaque modification du code (les *commits*). **GitHub** héberge le dépôt en ligne. Pour un ingénieur data, c'est indispensable : revue de code, retour en arrière, intégration continue (lancer les tests automatiquement à chaque modification avec GitHub Actions).

Le dépôt du projet contient aussi un fichier `.gitattributes`, qui force des fins de ligne Linux pour les scripts shell. Sans lui, un script écrit sous Windows peut échouer dans un conteneur Linux.

### 8.7 Récapitulatif : toutes les technologies du projet

| Technologie | Version | Catégorie | Rôle en une phrase |
|---|---|---|---|
| **Apache Kafka** (KRaft) | 3.8 | transport d'événements | reçoit, ordonne et garde les messages des camions et les alertes |
| **Apache Spark** (PySpark) | 3.5.3 | moteur de calcul distribué | exécute les 9 requêtes du pipeline |
| **Structured Streaming** | inclus dans Spark | moteur de streaming | traite les flux en micro-batchs, avec état et exactly-once |
| **Delta Lake** | 3.2.1 | format de table (lakehouse) | stocke bronze, silver et gold avec des transactions |
| **Parquet** | — | format de fichier | stockage en colonnes sous les tables Delta |
| **PostgreSQL** | 16 | base relationnelle | couche de service pour le tableau de bord |
| **Python** | 3.11 / 3.12 | langage | tout le code du projet |
| **pandas, NumPy, PyArrow** | 2.2, 1.26, 17 | calcul en Python | UDF vectorisées, état arbitraire |
| **aiokafka, confluent-kafka** | 0.12, 2.6 | clients Kafka | envoi des messages et des alertes |
| **psycopg** | 3.2 | client PostgreSQL | écritures et lectures en base |
| **deltalake** (delta-rs) | 0.22 | lecture Delta sans Spark | vérifications dans les tests |
| **FastAPI + Uvicorn** | 0.115, 0.32 | serveur web | API du tableau de bord |
| **Leaflet** | 1.9.4 | carte web | carte satellite en direct |
| **Docker + Compose** | — | conteneurs | lance toute la plateforme d'une commande |
| **Git + GitHub** | — | gestion de versions | historique et publication du code |

---

## 9. Le projet de bout en bout : la vie d'un message

Suivons un message du camion SN-TRK-076, qui se fait siphonner son carburant à l'arrêt.

```mermaid
sequenceDiagram
    participant C as Camion SN-TRK-076
    participant K as Kafka positions
    participant B as Spark bronze
    participant S as Spark silver
    participant G as Spark gold_fenetres
    participant P as PostgreSQL
    participant KA as Kafka alertes-flotte
    participant T as Tableau de bord

    C->>K: position toutes les 2 s, vitesse 0, carburant en baisse
    par en parallèle
        K->>B: micro-batch : copie brute dans bronze/flux
    and
        K->>S: micro-batch : validation, dédoublonnage
        S->>S: écrit silver/positions (ou silver/rejets)
    end
    S-->>G: gold lit silver/positions en flux
    G->>G: fenêtre d'1 min du camion : vitesse max sous 3 km/h, baisse de 9 points
    G->>P: alerte SIPHONNAGE (publie = false)
    P->>KA: outbox : publication de l'alerte
    P->>P: publie = true
    T->>P: toutes les 3 s : nouvelles alertes ?
    P-->>T: alerte affichée, camion en rouge sur la carte
```

### Étape 1 : le simulateur produit le message
`producer/producer.py` fait rouler 150 camions sur les 6 corridors (`referentiel/reseau.json`). Toutes les 20 secondes, il lance un **scénario suspect** sur un camion au hasard. Il injecte aussi des défauts : 2 % de doublons, des retards de 0,5 à 3 s, des messages invalides.

### Étape 2 : Kafka reçoit et range
Le message arrive dans le topic `positions`, dans la partition choisie par sa clé `SN-TRK-076`. Il y reste 6 heures.

### Étape 3 : bronze archive tout
La requête `bronze` copie chaque message tel quel dans la table Delta `bronze/flux`, avec sa partition, son offset et l'heure d'ingestion. C'est l'**archive** : rien n'est filtré.

### Étape 4 : silver nettoie
La requête `silver_positions` lit le même topic Kafka, en parallèle. Elle :
1. **décode** le JSON avec un schéma explicite (`from_json`) ;
2. **contrôle** chaque champ et attribue un **motif** de rejet si besoin ;
3. **dédoublonne** sur `msg_id`, dans un watermark d'1 minute ;
4. écrit les messages valides dans `silver/positions`, et les rejets dans `silver/rejets` et dans PostgreSQL.

```python
motif = (F.when(F.col("msg_id").isNull() & F.col("event_ms").isNull(), "JSON_INVALIDE")
          .when(F.col("camion_id").isNull(), "CAMION_ABSENT")
          .when(~F.col("lat").between(LAT_MIN, LAT_MAX) | ~F.col("lon").between(LON_MIN, LON_MAX), "HORS_ZONE")
          .when(~F.col("vitesse_kmh").between(0, 200), "VITESSE_INVALIDE")
          .when(~F.col("carburant_pct").between(0, 100), "CARBURANT_INVALIDE"))
```

### Étape 5 : gold détecte
Six requêtes gold travaillent :

| Requête | Lit | Produit |
|---|---|---|
| `gold_fenetres` | silver/positions | EXCES_VITESSE, SURCHAUFFE, **SIPHONNAGE** |
| `gold_arret` | silver/positions | ARRET_PROLONGE |
| `gold_corridor` | silver/positions | SORTIE_CORRIDOR |
| `gold_livraison` | silver/livraisons + silver/positions | LIVRAISON_SUSPECTE |
| `gold_kpi` | silver/positions | KPI par minute et par corridor |
| `gold_positions` | Kafka (même validation que silver) | dernière position de chaque camion |

Pour notre camion : dans sa fenêtre d'1 minute, la vitesse maximale est inférieure à 3 km/h, il y a au moins 10 relevés, et le carburant a baissé de 9 points. La règle SIPHONNAGE se déclenche.

### Étape 6 : l'alerte est écrite partout, une seule fois
L'alerte reçoit un identifiant **déterministe** : `SIPHONNAGE:SN-TRK-076:20261226T1238` (règle, camion, début de la fenêtre). Elle est écrite :
- dans Delta `gold/alertes`, par un `MERGE` sur cet identifiant ;
- dans PostgreSQL, par un `INSERT … ON CONFLICT DO NOTHING` ;
- dans Kafka `alertes-flotte`, par le motif outbox (partie 10).

### Étape 7 : l'opérateur la voit
Le tableau de bord affiche l'alerte en haut du fil, colore le camion en rouge sur la carte. L'opérateur clique : la carte se centre sur le camion. Il acquitte l'alerte avec un commentaire.

**Durée totale mesurée** : environ 20 à 45 secondes entre le relevé du camion et l'alerte en base.

---

## 10. Fiabilité : exactly-once, pannes et idempotence

### 10.1 Les trois niveaux de garantie

| Garantie | Signification | Risque |
|---|---|---|
| **Au plus une fois** (*at-most-once*) | un message est traité 0 ou 1 fois | perte de données |
| **Au moins une fois** (*at-least-once*) | 1 fois ou plus | doublons |
| **Exactement une fois** (*exactly-once*) | exactement 1 fois | le plus difficile |

> **Analogie : le virement bancaire.** Si la connexion coupe pendant un virement, vous voulez être sûr que l'argent est parti **une seule fois** : ni zéro (le fournisseur n'est pas payé), ni deux (vous payez double).

### 10.2 Comment on obtient « exactement une fois »

Le secret : **rejouer + idempotence**.
- Spark peut toujours **rejouer** un micro-batch (grâce au checkpoint, il sait quels offsets relire).
- Si chaque écriture est **idempotente** (la refaire ne change rien), le rejeu ne crée pas de doublon.

> **Idempotent** : une opération qu'on peut répéter sans changer le résultat. Appuyer sur le bouton d'ascenseur deux fois ne fait pas venir deux ascenseurs.

| Écriture | Technique d'idempotence |
|---|---|
| Kafka → Delta (bronze) | sortie Delta transactionnelle + offsets dans le checkpoint : Spark sait si le batch a été validé |
| `foreachBatch` → Delta | `txnAppId` + `txnVersion = batch_id` : Delta ignore une version déjà écrite |
| Alertes → Delta gold | `MERGE` sur `alert_id` : une alerte déjà présente n'est pas réinsérée |
| → PostgreSQL | `INSERT … ON CONFLICT DO NOTHING` / upsert sur une clé déterministe |

Le code réel :

```python
def delta_append(df, table_path: str, app_id: str, batch_id: int) -> None:
    (df.write.format("delta").mode("append")
       .option("txnAppId", app_id).option("txnVersion", batch_id)   # rejouer le batch N : ignoré
       .save(table_path))
```

### 10.3 Le motif *outbox* pour Kafka

Écrire vers Kafka depuis Spark n'est garanti qu'« au moins une fois ». Pour publier chaque alerte une seule fois :

```mermaid
sequenceDiagram
    participant S as Spark foreachBatch
    participant P as PostgreSQL alertes
    participant K as Kafka alertes-flotte
    S->>P: INSERT alerte, publie = false
    S->>P: SELECT les alertes non publiées
    S->>K: publie (producteur idempotent, acks = all)
    K-->>S: accusé de réception
    S->>P: UPDATE publie = true
    Note over S,P: Si Spark tombe avant l'UPDATE, l'alerte sera republiée avec la même clé, et le consommateur la dédoublonne.
```

> **Analogie : le cahier d'envoi.** On note d'abord le courrier à envoyer dans un cahier, on l'envoie, puis on coche « envoyé ». Si on est interrompu, on sait ce qui reste à envoyer.

### 10.4 Ce que vérifient les tests

| Test | Ce qu'il prouve | Résultat |
|---|---|---|
| **Bout en bout** (`tests/e2e_check.py`) | 8 camions de test rejouent les 6 situations + doublon, retard de 3 min, vitesse négative, GPS hors zone : les 6 alertes attendues, une seule fois, rien de plus | 17/17 |
| **Panne** (`tests/failover.sh` + `exactly_once_check.py`) | Spark tué en plein flux puis relancé : 0 doublon en bronze, silver et Kafka ; PostgreSQL ⊆ Delta gold ; Kafka = PostgreSQL | 6/6 |

**Un bon test de streaming** utilise des **identifiants uniques** (ici `TST…`) pour ne pas gêner le flux réel, et **attend** les résultats avec un délai maximal, au lieu de vérifier trop tôt. (Un test du projet échouait parce qu'il vérifiait les rejets avant que silver les ait écrits : c'était le test qui était faux, pas le pipeline.)

---

## 11. Performance : diagnostiquer et optimiser

### 11.1 La méthode : mesurer avant de changer

La première version mettait **environ 2 minutes** à lever une alerte. Voici la démarche suivie, à reproduire sur n'importe quel pipeline.

```mermaid
flowchart TD
    A["Symptôme : alertes en ~110 s"] --> B["Décomposer la durée des micro-batchs<br/>(durationMs du listener)"]
    B --> C["addBatch = 95 % du temps<br/>17 s pour écrire ~1 000 lignes !"]
    C --> D["Regarder CPU et mémoire<br/>(docker stats, top -H)"]
    D --> E["Ramasse-miettes Java en continu<br/>mémoire du driver pleine"]
    C --> F["Lire le code des écritures"]
    F --> G["MERGE qui recalcule le micro-batch<br/>autoCompact dans chaque écriture"]
    C --> H["Compter les sauts<br/>Kafka → bronze → silver → gold"]
    H --> I["Un saut inutile : ~20 s"]
    E --> J["Corrections ciblées"]
    G --> J
    I --> J
    J --> K["Résultat : alertes en 19 à 40 s<br/>tests toujours 17/17"]
```

### 11.2 Les cinq corrections et ce qu'elles enseignent

| Correction | Leçon générale |
|---|---|
| Mémoire du driver 1,4 → 1,8 Go | un GC permanent ralentit tout : surveiller l'occupation mémoire |
| Silver lit Kafka au lieu de bronze | chaque saut entre deux requêtes ajoute de la latence |
| `autoCompact` désactivé, `OPTIMIZE` périodique | ne pas faire de maintenance dans le chemin critique |
| Le `MERGE` réutilise les lignes collectées | une action Spark recalcule tout : ne pas calculer deux fois |
| `local[4]` → `local[6]` | 9 requêtes sur 4 cœurs : les tâches faisaient la queue |

Résultat mesuré :

| Règle | Avant | Après |
|---|---|---|
| Excès de vitesse | 110 s | 26 s |
| Surchauffe | 113 s | 19 s |
| Siphonnage | 110 s | 27 s |
| Sortie de corridor | 112 s | 31 s |
| Arrêt prolongé | 186 s | 33 s |
| Livraison suspecte | 118 s | 40 s |

### 11.3 La liste de contrôle des performances Spark

À vérifier dans cet ordre sur n'importe quel job :

1. **Le plan** : `df.explain()` ou l'interface Spark (onglet SQL). Y a-t-il des shuffles inutiles ? Les filtres sont-ils appliqués tôt ?
2. **Les partitions** : leur nombre et leur taille (idéalement 100 à 200 Mo en batch). `spark.sql.shuffle.partitions` adapté au volume ?
3. **Le déséquilibre** : une tâche beaucoup plus longue que les autres ? (onglet Stages)
4. **Les jointures** : la petite table est-elle diffusée (broadcast) ?
5. **Les UDF Python** : remplaçables par des fonctions natives ? Sinon, en UDF pandas ?
6. **Les calculs répétés** : plusieurs actions sur le même DataFrame sans `persist()` ?
7. **La mémoire** : temps de GC dans l'onglet Executors, débordements sur disque (*spill*).
8. **Les petits fichiers** : compactage régulier (`OPTIMIZE`).
9. **En streaming** : durée des micro-batchs vs trigger, taille de l'état, fraîcheur du watermark, `maxOffsetsPerTrigger`.

### 11.4 Lire l'interface Spark (http://localhost:4040)

| Onglet | Ce qu'on y lit |
|---|---|
| **Jobs** | les jobs, leur durée, ceux qui échouent |
| **Stages** | les étapes, la durée de chaque tâche, les shuffles, le déséquilibre |
| **SQL / DataFrame** | le plan physique, avec les métriques de chaque opérateur |
| **Executors** | mémoire, temps de GC, tâches en échec |
| **Structured Streaming** | débit d'entrée et de traitement, durée des batchs, état, par requête |

---

## 12. Spark face aux autres technologies

### 12.1 Spark face aux moteurs de streaming

| Critère | **Spark Structured Streaming** | **Apache Flink** | **Kafka Streams** | **Apache Beam / Google Dataflow** |
|---|---|---|---|---|
| Modèle | micro-batch (par défaut) | événement par événement | événement par événement | modèle unifié, exécuté par un « runner » |
| Latence typique | 1 s à quelques dizaines de s | millisecondes | millisecondes | dépend du runner |
| Batch + streaming | ✅ excellent, même API | ✅ (batch moins mûr que Spark) | ❌ streaming seulement | ✅ |
| Gestion de l'état | bonne | **excellente** (état énorme, RocksDB, savepoints) | bonne (état local + topics Kafka) | dépend du runner |
| Langages | Python, Scala, Java, SQL | Java, SQL, Python (PyFlink) | Java / Scala | Java, Python, Go |
| Déploiement | cluster Spark, Databricks, EMR… | cluster Flink, Kubernetes | **une simple bibliothèque** dans votre appli | Dataflow (géré) ou autre runner |
| Écosystème data / ML | **immense** | bon | limité à Kafka | moyen |
| Idéal pour | lakehouse, ETL, streaming « à la seconde », ML | détection temps réel critique, CEP | microservices sur Kafka | pipelines portables, GCP |

**Le même projet en Flink** (voir le projet `flink-supervision-aml` du même auteur) atteint des latences de quelques secondes, mais demande plus de travail pour le batch et l'historique. Spark gagne quand on veut **une seule plateforme** pour l'historique, l'analyse, le streaming et le machine learning.

### 12.2 Spark face aux outils sur une seule machine

| Outil | Quand le préférer à Spark |
|---|---|
| **pandas** | quelques centaines de Mo, exploration, scripts |
| **Polars** | jusqu'à des dizaines de Go sur une machine, très rapide (Rust) |
| **DuckDB** | SQL analytique sur fichiers Parquet locaux, sans serveur |

**Règle pratique** : si les données tiennent confortablement sur une machine, Polars ou DuckDB sont plus simples et souvent plus rapides. Spark devient intéressant quand les données ou les calculs dépassent une machine, ou quand on a besoin du streaming et de la tolérance aux pannes.

### 12.3 Spark face aux entrepôts de données cloud

| | **Spark + lakehouse (Delta/Iceberg)** | **Snowflake / BigQuery / Redshift** |
|---|---|---|
| Interface | code (Python, Scala) + SQL | SQL avant tout |
| Stockage | vos fichiers, format ouvert | format propriétaire (de plus en plus ouvert à Iceberg) |
| Flexibilité | totale (ML, streaming, code arbitraire) | moindre, mais très simple |
| Exploitation | plus de réglages | presque rien à gérer |
| Coût | maîtrisable, mais à surveiller | à l'usage, peut grimper |

Beaucoup d'entreprises combinent les deux : Spark pour l'ingestion et les transformations lourdes, un entrepôt ou un moteur SQL (Trino) pour l'analyse.

### 12.4 Spark face à Hadoop MapReduce

MapReduce écrit sur disque entre chaque étape ; Spark garde les données en mémoire et optimise le plan entier. MapReduce n'est plus utilisé pour de nouveaux projets. HDFS (le stockage de Hadoop) est progressivement remplacé par le stockage objet (S3, ADLS, GCS).

### 12.5 Arbre de décision

```mermaid
flowchart TD
    A["Mes données tiennent-elles<br/>sur une machine ?"] -->|"oui"| B["Besoin de temps réel ?"]
    A -->|"non"| C["Besoin de temps réel ?"]
    B -->|"non"| D["pandas / Polars / DuckDB"]
    B -->|"oui, simple"| E["Kafka Streams ou<br/>un consommateur Python"]
    C -->|"non"| F["Spark batch<br/>ou entrepôt cloud (SQL)"]
    C -->|"oui"| G["Latence exigée ?"]
    G -->|"moins d'1 s, état complexe"| H["Apache Flink"]
    G -->|"quelques secondes OK,<br/>batch + ML sur la même plateforme"| I["Spark Structured Streaming"]
```

---

## 13. Passer en production

Ce projet est une démonstration sur un PC. Voici ce qui change en production.

| Domaine | Démonstration | Production |
|---|---|---|
| **Cluster Spark** | mode local, 6 cœurs | Kubernetes, Databricks, EMR ou Dataproc ; plusieurs executors ; autoscaling |
| **Kafka** | 1 broker | 3 brokers ou plus, réplication 3, `min.insync.replicas = 2` |
| **Stockage** | volume Docker | stockage objet (S3, ADLS, GCS) pour le lac **et** les checkpoints |
| **Schémas** | schéma dans le code | **Schema Registry** (Avro ou Protobuf), compatibilité contrôlée |
| **Catalogue** | chemins de fichiers | catalogue (Unity Catalog, Hive Metastore, Glue, Polaris) : droits, lignage |
| **Orchestration** | `docker compose` | Airflow, Dagster ou Databricks Workflows pour le batch et l'entretien |
| **Supervision** | onglet « Pipeline Spark » | Prometheus + Grafana, alertes sur la fraîcheur et les échecs |
| **Qualité des données** | rejets motivés | règles déclarées (Great Expectations, Delta constraints, DLT expectations) |
| **Sécurité** | mots de passe de démonstration | secrets dans un coffre (Vault, Key Vault), TLS, authentification Kafka (SASL) |
| **Déploiement** | à la main | CI/CD : tests automatiques, images versionnées, déploiement progressif |
| **Évolution** | on repart de zéro | migration des checkpoints planifiée, versions de requêtes |

**Les questions à se poser avant la mise en production :**
- Que se passe-t-il si Kafka, Spark ou PostgreSQL tombe ? (tester les pannes)
- Combien de temps de panne peut-on rattraper ? (rétention Kafka > durée de panne maximale)
- Comment modifier une règle sans perdre l'état ? (versionner les requêtes et leurs checkpoints)
- Comment savoir que le pipeline est en retard avant que le métier ne s'en plaigne ? (alerte sur la fraîcheur)
- Combien ça coûte par jour, et par message ?

---

## 14. Devenir ingénieur data Spark : parcours, exercices, entretien

### 14.1 Les compétences d'un ingénieur data

```mermaid
flowchart TB
    A["Fondations<br/>SQL · Python · Linux · Git"] --> B["Modélisation<br/>schémas, partitionnement,<br/>médaillon, étoile"]
    B --> C["Traitement<br/>Spark batch puis streaming"]
    C --> D["Stockage<br/>Parquet, Delta / Iceberg,<br/>stockage objet"]
    D --> E["Transport<br/>Kafka"]
    E --> F["Exploitation<br/>Docker, Kubernetes, orchestration,<br/>supervision, CI/CD"]
    F --> G["Architecture<br/>choisir, dimensionner,<br/>justifier les compromis"]
```

### 14.2 Parcours d'apprentissage conseillé

| Étape | Objectif | Pratique sur ce projet |
|---|---|---|
| 1 | **SQL solide** : jointures, agrégations, fonctions de fenêtre (`ROW_NUMBER`, `LAG`) | requêter `alertes`, `progression` dans PostgreSQL |
| 2 | **Python** et **pandas** | lire `docs/` et les tests |
| 3 | **Spark batch** : DataFrame, plan, partitions, shuffle, jointures | lire `bronze/flux` en batch et refaire des statistiques |
| 4 | **Structured Streaming** : triggers, watermark, état, checkpoints | modifier une règle (exercices ci-dessous) |
| 5 | **Delta Lake** : journal, MERGE, time travel, OPTIMIZE, VACUUM | explorer `_delta_log`, faire un time travel |
| 6 | **Kafka** : topics, partitions, offsets, groupes de consommateurs | lire un topic en ligne de commande |
| 7 | **Exploitation** : Docker, supervision, tests de panne | lancer `tests/failover.sh` et l'expliquer |
| 8 | **Architecture** : savoir justifier chaque choix | réécrire la partie 12 avec vos propres mots |

Certifications utiles : *Databricks Certified Associate Developer for Apache Spark*, puis *Data Engineer Associate / Professional*.

### 14.3 Exercices sur le projet (du plus simple au plus dur)

1. **Lire le code** : retrouver dans `spark/app/pipeline.py` les 9 requêtes et, pour chacune, sa source, sa sortie et son watermark.
2. **Changer un seuil** : faire passer l'excès de vitesse de 100 à 90 km/h. Relancer, observer les alertes. Faut-il remettre le checkpoint à zéro ? (Indice : la structure de l'état ne change pas.)
3. **Explorer Delta** : avec `deltalake` (Python) ou Spark, lire `silver/positions` à une version précédente (`versionAsOf`). Lister les fichiers de `_delta_log`.
4. **Ajouter une règle simple** : « carburant sous 10 % » (alerte MINEURE). Une seule alerte par camion et par heure. Écrire son test dans `e2e_check.py`.
5. **Mesurer** : dans PostgreSQL, calculer la durée moyenne des micro-batchs par requête et par minute sur la dernière heure.
6. **Ajouter une fenêtre glissante** : vitesse moyenne sur 5 minutes, recalculée toutes les minutes, par corridor.
7. **Provoquer une panne** : tuer Spark pendant 5 minutes, le relancer, mesurer le temps de rattrapage. Que fait `maxOffsetsPerTrigger` ?
8. **Ajouter une règle avec état** : « le camion a fait demi-tour sans livrer » (état par camion, avec délai d'expiration).
9. **Passer à l'échelle** : régler le simulateur sur 1 000 camions. Quelle requête sature en premier ? Comment la soulager ?
10. **Architecture** : proposer et justifier une version de production sur le cloud de votre choix (schéma, coûts, supervision).

### 14.4 Questions d'entretien, avec réponses

**Q1. Quelle est la différence entre une transformation et une action ?**
Une transformation (`where`, `select`, `groupBy`) décrit un calcul sans l'exécuter (évaluation paresseuse). Une action (`count`, `collect`, `write`) déclenche l'exécution d'un job. Chaque action relance le calcul depuis la source, sauf si on a mis en cache.

**Q2. Qu'est-ce qu'un shuffle et pourquoi est-il coûteux ?**
C'est la redistribution des données entre partitions, nécessaire pour regrouper ou joindre par clé. Il implique sérialisation, écriture sur disque et transfert réseau. On le réduit en filtrant tôt, en diffusant les petites tables (broadcast) et en choisissant bien le nombre de partitions.

**Q3. Que se passe-t-il si un executor tombe en panne ?**
Spark connaît la lignée (le plan) de chaque partition : il relance les tâches perdues sur un autre executor. En streaming, le checkpoint permet en plus de reprendre au dernier micro-batch validé.

**Q4. Expliquez le watermark.**
C'est la limite de retard tolérée, calculée comme le plus grand temps d'événement vu moins une tolérance. Il permet à Spark de finaliser les fenêtres et de libérer l'état. Les données plus vieilles que le watermark sont écartées. Compromis : plus de tolérance = plus de retardataires acceptés, mais plus de mémoire et de latence.

**Q5. `append`, `update`, `complete` : quand utiliser chacun ?**
`append` pour des lignes définitives (avec watermark si agrégation), `update` pour des résultats qui évoluent et qu'on veut au plus tôt, `complete` uniquement pour de petits agrégats.

**Q6. Comment garantir l'exactly-once de bout en bout ?**
Source rejouable (Kafka), checkpoint (offsets et état), et sortie idempotente ou transactionnelle (Delta, `txnAppId`/`txnVersion`, MERGE, upsert sur clé déterministe). Pour une sortie non transactionnelle comme Kafka, le motif outbox.

**Q7. Pourquoi `foreachBatch` doit-il être idempotent ?**
Parce qu'après une panne, Spark peut rejouer un micro-batch dont l'écriture avait déjà (partiellement) eu lieu. Le `batch_id` sert de clé d'idempotence.

**Q8. Pourquoi Delta Lake plutôt que des fichiers Parquet ?**
Transactions ACID, écritures concurrentes sûres, MERGE/UPDATE/DELETE, schéma imposé, voyage dans le temps, et source/sortie de streaming fiable.

**Q9. À quoi servent OPTIMIZE et VACUUM ? Quel est le risque de VACUUM ?**
OPTIMIZE compacte les petits fichiers ; VACUUM efface ceux qui ne sont plus référencés. Avec un délai trop court, VACUUM peut effacer des fichiers que des lecteurs (requêtes en retard, time travel) doivent encore lire.

**Q10. Spark ou Flink pour de la détection de fraude ?**
Si la latence doit être sous la seconde et l'état très gros ou complexe (séquences d'événements) : Flink. Si quelques secondes suffisent et que l'on veut la même plateforme pour l'historique, l'analyse et le machine learning : Spark. Toujours justifier par les exigences métier.

**Q11. Votre job Spark est lent. Que faites-vous ?**
Mesurer d'abord : interface Spark (stages, durée des tâches, déséquilibre, GC, spill), plan d'exécution. Puis agir sur la cause : partitions, broadcast, filtres plus tôt, UDF natives, cache, mémoire, petits fichiers. Dans ce projet : la décomposition de `durationMs` a montré que l'écriture prenait 95 % du temps.

**Q12. Qu'est-ce que l'architecture médaillon ?**
Bronze (brut, complet, rejouable), silver (propre, validé, dédoublonné), gold (prêt pour le métier). Elle sépare les responsabilités et permet de recalculer en cas d'erreur.

**Q13. Comment modifier une requête de streaming en production sans tout casser ?**
Distinguer les changements compatibles avec le checkpoint (filtre, seuil) de ceux qui ne le sont pas (source, clés et structure de l'état). Pour les seconds : nouvelle requête avec un nouveau checkpoint, démarrée à un offset choisi, éventuellement en parallèle de l'ancienne avant bascule.

**Q14. Pourquoi les tâches de ce projet utilisent-elles 3 partitions de shuffle et pas 200 ?**
Avec environ 75 messages/s, chaque micro-batch contient quelques centaines de lignes. 200 partitions créeraient 200 tâches quasi vides à chaque micro-batch : du surcoût pur. Et en streaming avec état, ce nombre est figé dans le checkpoint.

**Q15. Kafka garantit-il l'ordre des messages ?**
Oui, mais seulement **à l'intérieur d'une partition**. Pour garder l'ordre des événements d'une même entité (un camion), on utilise son identifiant comme clé : tous ses messages vont dans la même partition.

**Q16. Que signifient `acks=all` et `min.insync.replicas=2` ?**
Le producteur n'obtient la confirmation qu'une fois le message écrit sur toutes les copies synchronisées, et il faut au moins 2 copies synchronisées pour accepter une écriture. Un message confirmé survit donc à la perte d'une machine.

**Q17. Comment Spark sait-il où il en est dans Kafka ?**
Il enregistre lui-même les offsets de chaque micro-batch dans son **checkpoint**, au lieu de s'appuyer sur les offsets du groupe de consommateurs. C'est ce qui lui permet d'associer exactement offsets lus et écritures validées.

**Q18. Comment choisir la durée de rétention d'un topic ?**
Plus longue que la plus longue panne qu'on veut pouvoir rattraper, et que la fenêtre de rejeu souhaitée. Dans ce projet : 6 h, car l'historique complet est conservé dans la table bronze.

**Q19. Combien de partitions pour un topic ?**
Assez pour le parallélisme visé (une partition est lue par un seul membre d'un groupe, et donne une tâche Spark par micro-batch), sans excès. On ne peut pas en retirer ensuite, et en ajouter déplace certaines clés : on dimensionne dès le départ.

**Q20. Pourquoi une couche de service PostgreSQL en plus du lac Delta ?**
Le lac est fait pour analyser de gros volumes. Un tableau de bord fait des milliers de petites requêtes très rapides : une base relationnelle indexée y répond en quelques millisecondes.

### 14.5 Ce qu'il faut savoir expliquer sur ce projet en entretien

- **Le besoin** en deux phrases et les 6 règles.
- **Le schéma d'architecture** au tableau, et pourquoi silver lit Kafka.
- **Une règle avec état** de bout en bout (arrêt prolongé ou livraison suspecte).
- **L'exactly-once** : où sont les checkpoints, comment chaque écriture est idempotente, l'outbox.
- **Un problème rencontré et sa solution** : la latence divisée par 4, ou le VACUUM qui a cassé les lecteurs.
- **Les limites** et ce que vous feriez en production.

---

## 15. Glossaire

Tous les termes techniques du guide, par ordre alphabétique. Le numéro entre crochets renvoie à la partie où le terme est expliqué en détail.

| Terme | Définition simple |
|---|---|
| **ACID** | les quatre garanties d'une transaction : **a**tomicité (tout ou rien), **c**ohérence (les règles restent vraies), **i**solation (les transactions ne se gênent pas), **d**urabilité (ce qui est validé n'est pas perdu) [7.2] |
| **acks** | réglage d'un producteur Kafka : combien de copies doivent confirmer un message avant qu'il soit considéré comme reçu. `acks=all` : toutes les copies à jour [4.3] |
| **Action (Spark)** | opération qui déclenche vraiment le calcul (`count`, `collect`, `write`). Avant une action, Spark ne fait que noter le plan [5.4] |
| **Agrégation** | résumer plusieurs lignes en une : somme, moyenne, comptage, maximum [0.3] |
| **API** | la façon officielle de demander quelque chose à un programme, comme le menu d'un restaurant [0.2] |
| **API REST** | ensemble d'adresses web (*endpoints*) qui renvoient des données, souvent en JSON [8.4] |
| **append (mode)** | mode de sortie du streaming : on n'écrit que les nouvelles lignes, jamais de mise à jour [6.4] |
| **applyInPandasWithState** | fonction de Spark qui permet d'écrire en Python (pandas) une logique qui garde un état par clé d'un micro-batch à l'autre ; utilisée pour la règle ARRET [6.7] |
| **AQE** | *Adaptive Query Execution* : Spark corrige son plan pendant l'exécution, selon la taille réelle des données [5.7] |
| **Arrow** | format en mémoire organisé en colonnes, qui permet d'échanger très vite des données entre la JVM et Python [5.8] |
| **Avro, Protobuf** | formats binaires compacts pour les messages, avec un schéma strict ; alternatives au JSON [4.4] |
| **Backpressure (contre-pression)** | mécanisme qui ralentit la lecture quand le traitement n'arrive pas à suivre ; dans Spark, `maxOffsetsPerTrigger` limite la taille de chaque micro-batch [6.2] |
| **Base de données** | logiciel qui stocke des tables et répond à des questions en SQL (PostgreSQL) [0.3] |
| **Batch** | traitement d'un ensemble fini de données d'un coup, comme le facteur qui passe une fois par jour [2.1] |
| **Bibliothèque** | code déjà écrit qu'on importe dans son programme [0.2] |
| **Broadcast** | Spark envoie une petite table à toutes les machines pour éviter un shuffle lors d'une jointure [5.5] |
| **Broker** | un serveur Kafka : il reçoit, stocke et distribue les messages [4.3] |
| **Bronze, silver, gold** | les trois couches de l'architecture médaillon : brut, nettoyé, prêt pour le métier [3.2] |
| **Catalyst** | l'optimiseur de Spark : il réécrit votre requête pour la rendre plus rapide avant de l'exécuter [5.7] |
| **CDC** | *Change Data Capture* : capter chaque modification d'une base de données et la publier comme un flux (outil : Debezium) [4.4] |
| **CDN** | réseau de serveurs qui distribue des fichiers publics près de l'utilisateur [0.4] |
| **Checkpoint** | dossier où une requête de streaming sauvegarde où elle en est (offsets, état). Après une panne, elle repart de là [6.8] |
| **Clé de message** | valeur qui décide de la partition Kafka : même clé, même partition, donc ordre garanti [4.3] |
| **Cloud** | machines et services loués à la demande (AWS, Azure, Google Cloud) [0.1] |
| **Cluster, nœud** | groupe de machines qui travaillent ensemble ; chaque machine est un nœud [0.1] |
| **Commit** | moment où une transaction devient définitive ; dans Delta, chaque commit est un fichier du journal `_delta_log` [7.2] |
| **Compactage (Delta)** | regrouper beaucoup de petits fichiers en quelques gros, avec `OPTIMIZE` [7.3] |
| **Compactage (Kafka)** | politique de rétention qui ne garde que le dernier message de chaque clé [4.3] |
| **complete (mode)** | mode de sortie du streaming : on réécrit tout le résultat à chaque micro-batch [6.4] |
| **Conteneur** | programme lancé à partir d'une image Docker, isolé du reste de la machine, comme un conteneur de bateau [8.2] |
| **Consommateur, producteur** | le programme qui lit des messages dans Kafka, et celui qui en écrit [4.3] |
| **Contrôleur (Kafka)** | broker chargé de gérer les métadonnées du cluster en mode KRaft [4.3] |
| **CPU, cœur** | le processeur et ses unités de calcul parallèles [0.1] |
| **DataFrame** | une table de données manipulée par Spark (ou pandas), avec des colonnes nommées et typées [5.6] |
| **Data lake (lac de données)** | stockage de fichiers bruts à bas coût (disque, S3), sans garanties de base de données [7.1] |
| **Databricks** | entreprise fondée par les créateurs de Spark ; propose Spark et Delta Lake en service cloud [5.1] |
| **Debezium** | outil de CDC qui publie dans Kafka les modifications d'une base [4.4] |
| **Dédoublonnage** | supprimer les messages reçus plusieurs fois [2.5] |
| **Delta Lake** | format de table posé sur des fichiers Parquet, avec un journal de transactions qui apporte ACID, MERGE et retour dans le temps [7] |
| **Distribué** | réparti sur plusieurs machines [0.1] |
| **Docker, Docker Compose** | Docker emballe un programme avec tout ce dont il a besoin ; Compose lance plusieurs conteneurs ensemble d'une seule commande [8.2] |
| **Driver** | le processus chef d'une application Spark : il découpe le travail et le distribue [5.2] |
| **dropDuplicatesWithinWatermark** | fonction de Spark qui supprime les doublons en ne gardant en mémoire que les clés récentes (dans le watermark) [6.7] |
| **DuckDB, Polars** | moteurs d'analyse très rapides sur une seule machine ; alternatives à Spark pour les petits volumes [12.2] |
| **Endpoint** | une adresse web précise d'une API, comme `/api/alertes` [0.4] |
| **Entrepôt de données** (*data warehouse*) | base faite pour l'analyse de gros volumes (Snowflake, BigQuery, Redshift) [3.1] |
| **ETL, ELT** | *Extract, Transform, Load* : extraire, transformer puis charger les données. ELT : charger d'abord, transformer ensuite dans l'entrepôt [3.1] |
| **Event time (temps d'événement)** | l'heure où le fait s'est produit, écrite dans le message [2.2] |
| **Exactly-once (exactement une fois)** | garantie que chaque message produit son effet une fois et une seule, même après une panne [10] |
| **Executor** | processus Spark qui exécute les tâches que le driver lui confie [5.2] |
| **FastAPI, uvicorn** | FastAPI : bibliothèque Python pour écrire une API web ; uvicorn : le serveur qui la fait tourner [8.4] |
| **Fenêtre** | regroupement des événements par tranche de temps : fixe (*tumbling*), glissante (*sliding*) ou par session [6.5] |
| **Flink** | moteur de streaming événement par événement, concurrent de Spark Structured Streaming, plus rapide sur la latence [12.1] |
| **foreachBatch** | sortie de streaming qui donne chaque micro-batch comme une table normale, pour écrire où l'on veut (MERGE, PostgreSQL, Kafka) [6.10] |
| **Framework** | bibliothèque qui impose une façon d'organiser le programme [0.2] |
| **GC (ramasse-miettes)** | nettoyage automatique de la mémoire Java ; s'il tourne en continu, le programme ralentit beaucoup [5.9] |
| **Groupe de consommateurs** | programmes qui se partagent les partitions d'un topic pour lire en parallèle [4.3] |
| **Hachage** (*hash*) | calcul qui transforme une valeur en un nombre ; Kafka s'en sert pour choisir la partition d'une clé [4.3] |
| **HDFS** | le système de fichiers distribué de Hadoop ; aujourd'hui souvent remplacé par le stockage objet (S3) [12.4] |
| **Horodatage** (*timestamp*) | date et heure précises attachées à une donnée [0.5] |
| **HTTP, URL** | le protocole du web, et l'adresse d'une page [0.4] |
| **Iceberg, Hudi** | formats de table concurrents de Delta Lake [7.4] |
| **Idempotent** | qu'on peut répéter sans changer le résultat : appuyer deux fois sur le bouton d'appel d'un ascenseur [10.2] |
| **Image Docker** | paquet figé contenant un programme et tout ce dont il a besoin ; on en lance des conteneurs [8.2] |
| **Index** | structure qui permet de retrouver vite des lignes, comme l'index d'un livre [8.1] |
| **ISR** | *in-sync replicas* : les copies d'une partition Kafka à jour avec le leader [4.3] |
| **Java, Scala, JVM** | deux langages et la machine virtuelle qui exécute leur code ; Spark et Kafka tournent dans la JVM [5.8] |
| **Job, stage, tâche** | les unités de travail de Spark : un job contient des stages, un stage contient une tâche par partition [5.3] |
| **Jointure** (*join*) | combiner deux tables par une colonne commune [0.3] |
| **JSON** | format texte d'échange de données, lisible par l'humain [2.4] |
| **Kafka** | plateforme qui transporte et conserve des flux de messages, comme un tapis roulant qui garde tout en mémoire [4] |
| **Kafka Connect, Kafka Streams, ksqlDB** | outils de l'écosystème Kafka : connecteurs sans code, bibliothèque Java de traitement, SQL en continu [4.4] |
| **Kappa** | architecture où tout est traité comme un flux, même le rejeu de l'historique [3.3] |
| **KPI** | indicateur clé suivi par le métier [0.5] |
| **KRaft** | mode de Kafka qui gère ses métadonnées lui-même, sans ZooKeeper [4.3] |
| **Kubernetes, YARN** | gestionnaires de cluster : ils attribuent les machines et les cœurs aux applications [5.2] |
| **Lakehouse** | lac de données qui offre les garanties d'un entrepôt, grâce à Delta, Iceberg ou Hudi [3.3] |
| **Lambda** | architecture avec deux chaînes séparées, une batch et une streaming, dont on fusionne les résultats [3.3] |
| **Latence** | délai entre l'événement et le résultat [2.3] |
| **Lazy evaluation (évaluation paresseuse)** | Spark note les transformations et ne calcule qu'au moment d'une action, pour tout optimiser d'un coup [5.4] |
| **Leader (Kafka)** | la copie principale d'une partition, qui reçoit les écritures ; les autres copies la suivent [4.3] |
| **Leaflet, tuile** | bibliothèque JavaScript de cartes ; une tuile est une petite image carrée du fond de carte [8.5] |
| **Log (journal)** | texte écrit par un programme pour dire ce qu'il fait [0.2] |
| **maxOffsetsPerTrigger** | option Spark qui limite le nombre de messages Kafka lus par micro-batch [6.2] |
| **Médaillon** | architecture en couches bronze, silver, gold [3.2] |
| **MERGE** | commande qui insère une ligne si elle est nouvelle, ou la met à jour si elle existe déjà [7.2] |
| **Micro-batch** | petit lot de données traité à chaque déclenchement en streaming (toutes les 2 s ici) [6.2] |
| **Offset** | numéro d'ordre d'un message dans une partition Kafka, comme un numéro de page [4.3] |
| **Open source** | logiciel au code public et gratuit [0.2] |
| **OPTIMIZE, VACUUM** | commandes d'entretien Delta : regrouper les petits fichiers, puis effacer les fichiers qui ne servent plus [7.3] |
| **Outbox** | enregistrer un message en base avant de le publier, pour qu'il soit publié une seule fois même après une panne [10.3] |
| **pandas, UDF pandas** | pandas : bibliothèque Python de tableaux en mémoire. Une UDF pandas est une fonction pandas que Spark applique par paquets, via Arrow [5.8] |
| **Parquet** | format de fichier en colonnes, compressé, standard de l'analytique [2.4] |
| **Partition** | morceau d'un jeu de données (Spark) ou d'un topic (Kafka), traité en parallèle des autres [4.3, 5.5] |
| **Pipeline** | chaîne d'étapes que les données traversent automatiquement [0.3] |
| **Port** | numéro qui désigne un programme sur une machine (`8095` pour le tableau de bord) [0.4] |
| **PostgreSQL** | base de données relationnelle open source ; ici, la vitrine qui sert les alertes au tableau de bord [8.1] |
| **Processing time (temps de traitement)** | l'heure où le système traite l'événement [2.2] |
| **Processus, thread** | un programme en cours d'exécution, et un fil de travail à l'intérieur [0.1] |
| **Producteur idempotent** | producteur Kafka dont les nouvelles tentatives ne créent pas de doublons [4.3] |
| **Py4J** | le pont qui permet à PySpark (Python) de piloter Spark (JVM) [5.8] |
| **PySpark** | l'interface Python de Spark [5.8] |
| **RAM** | mémoire de travail rapide, effacée à l'extinction [0.1] |
| **RDD** | la première API de Spark, bas niveau ; on utilise aujourd'hui les DataFrames [5.6] |
| **Référentiel** | données de référence qui changent peu (liste des camions, des corridors) [3.2] |
| **Rejet** | message invalide mis de côté avec la raison de son refus, au lieu d'être perdu [2.5] |
| **Réplication, facteur de réplication** | copie de chaque partition Kafka sur plusieurs brokers ; le facteur est le nombre de copies [4.3] |
| **Requête** | une question posée en SQL ; en streaming, un calcul qui tourne en continu [0.3] |
| **Rétention** | durée pendant laquelle Kafka garde les messages (6 h ici) [4.3] |
| **RocksDB** | base clé-valeur embarquée que Spark peut utiliser comme magasin d'état [6.9] |
| **S3, stockage objet** | stockage de fichiers dans le cloud, quasi illimité et peu cher [7.1] |
| **Schéma** | la liste des colonnes et de leurs types [2.4] |
| **Schema Registry** | service qui stocke les schémas des messages Kafka et refuse les messages incompatibles [4.4] |
| **Sérialisation** | transformer un objet en mémoire en octets pour l'envoyer ou le stocker (et l'inverse : désérialisation) [5.8] |
| **Serveur** | machine ou programme qui rend un service à d'autres [0.1] |
| **Shuffle** | redistribution des données entre partitions, via le réseau ; c'est l'opération la plus coûteuse de Spark [5.5] |
| **Sink (sortie)** | destination d'une requête de streaming : Delta, Kafka, PostgreSQL… [6.3] |
| **Skew (déséquilibre)** | quelques partitions beaucoup plus grosses que les autres, qui ralentissent tout le monde [5.5] |
| **skipChangeCommits** | option de lecture Delta qui ignore les commits de suppression ou de mise à jour (DELETE de purge) au lieu de s'arrêter [7.3] |
| **Source** | origine des données d'une requête de streaming : Kafka, Delta, fichiers [6.3] |
| **Spark** | moteur de calcul distribué qui traite de gros volumes en batch et en streaming [5] |
| **SQL** | langage pour interroger les tables d'une base [0.3] |
| **State store (magasin d'état)** | endroit où une requête de streaming garde ce qu'elle doit se rappeler entre deux micro-batchs [6.9] |
| **Streaming** | traitement en continu des données dès leur arrivée, comme le téléphone [2.1] |
| **Structured Streaming** | la partie de Spark qui traite les flux comme une table qui grandit sans fin [6] |
| **Topic** | catégorie de messages dans Kafka, comme une chaîne de télévision [4.3] |
| **Transaction** | groupe de modifications appliqué en entier ou pas du tout [0.3] |
| **Transformation (Spark)** | opération qui décrit un calcul (`filter`, `select`, `join`) sans l'exécuter tout de suite [5.4] |
| **Trigger** | rythme de déclenchement des micro-batchs (2 s ici) [6.2] |
| **Tungsten** | moteur d'exécution de Spark qui gère la mémoire efficacement et génère du code rapide [5.7] |
| **txnAppId, txnVersion** | options d'écriture Delta qui marquent chaque micro-batch : si le même lot est réécrit après une panne, Delta l'ignore [7.2] |
| **UDF** | *user-defined function* : fonction écrite par l'utilisateur et appliquée par Spark à chaque ligne [5.8] |
| **update (mode)** | mode de sortie du streaming : on écrit seulement les lignes nouvelles ou modifiées [6.4] |
| **Upsert** | insertion, ou mise à jour si la ligne existe déjà (`INSERT … ON CONFLICT` dans PostgreSQL) [8.1] |
| **Variable d'environnement** | réglage passé à un programme au démarrage [0.2] |
| **Volume Docker** | espace de stockage qui survit à la suppression d'un conteneur [8.2] |
| **Watermark (filigrane)** | limite de retard tolérée : au-delà, Spark considère qu'une fenêtre est finie et libère sa mémoire [6.6] |
| **ZooKeeper** | ancien système de coordination dont Kafka avait besoin avant KRaft [4.3] |

---

Pour aller plus loin :
- la [documentation officielle de Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html) ;
- la [documentation de Delta Lake](https://docs.delta.io/) ;
- le livre *Spark: The Definitive Guide* (Chambers et Zaharia) et *Learning Spark, 2nd Edition* ;
- les [choix techniques détaillés de ce projet](choix-techniques.md).

Auteur : Louis Lucien MENDY
