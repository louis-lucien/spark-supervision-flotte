# Choix techniques

Ce document explique les décisions prises sur le pipeline, les options écartées et les problèmes rencontrés.
Pour la vue d'ensemble, voir le [README](../README.md).

---

## 1. Une application, neuf requêtes

Toutes les requêtes tournent dans une seule application Spark (`spark/app/main.py`), chacune avec son propre checkpoint.

| Requête | Source | Sortie | Opérateur avec état |
|---|---|---|---|
| `bronze` | Kafka `positions`, `livraisons` | Delta `bronze/flux` (partitionné par topic) | aucun |
| `silver_positions` | Kafka `positions` | Delta `silver/positions`, `silver/rejets`, PostgreSQL `rejets` | dédoublonnage dans le watermark |
| `silver_livraisons` | Kafka `livraisons` | Delta `silver/livraisons` | dédoublonnage dans le watermark |
| `gold_fenetres` | Delta `silver/positions` | alertes vitesse, surchauffe, siphonnage | agrégation fenêtrée (1 min) |
| `gold_arret` | Delta `silver/positions` | alertes arrêt prolongé | `applyInPandasWithState` |
| `gold_corridor` | Delta `silver/positions` | alertes sortie de corridor | dédoublonnage des alertes |
| `gold_livraison` | Delta `silver/livraisons` + `silver/positions` | alertes livraison suspecte | jointure flux / flux |
| `gold_positions` | Kafka `positions` (validation partagée avec silver) | PostgreSQL `positions` | aucun |
| `gold_kpi` | Delta `silver/positions` | PostgreSQL `kpi_minute` | agrégation fenêtrée (1 min) |

**Pourquoi des requêtes séparées plutôt qu'une seule ?** Chaque requête a son checkpoint, son watermark et son mode de sortie (`append` ou `update`). Une règle peut être modifiée, et son checkpoint remis à zéro, sans toucher aux autres.
La contrepartie : chaque requête gold relit `silver/positions` de son côté, et les 9 requêtes se partagent les mêmes cœurs.

Si une requête échoue, l'application s'arrête (`awaitAnyTermination`) et Docker la relance. Chaque requête repart alors de son dernier micro-batch validé.

---

## 2. Silver lit Kafka, pas bronze

La première version enchaînait les trois couches : Kafka → bronze → silver → gold. Chaque saut ajoutait la durée d'un micro-batch (écriture Delta, commit), plus l'attente du déclenchement suivant. Le saut bronze → silver coûtait à lui seul environ 20 s.

Silver lit maintenant **les mêmes topics Kafka que bronze, en parallèle** :
- bronze reste l'archive brute, complète, y compris les messages invalides et ceux en retard, ce qui permet le rejeu et l'audit ;
- silver ne dépend plus de la vitesse d'écriture de bronze ;
- les deux requêtes ont leurs propres offsets dans leur checkpoint, donc chacune voit tous les messages, une seule fois.

**Option écartée** : appliquer les règles gold directement sur Kafka. On gagnerait encore un saut, mais la validation et le dédoublonnage seraient dupliqués dans chaque règle, et la couche silver perdrait son rôle de source de vérité « propre ».

---

## 3. Temps d'événement et watermarks

| Requête | Watermark | Raison |
|---|---|---|
| Dédoublonnage silver | 1 min | Un doublon peut arriver plusieurs secondes après l'original. Au-delà d'1 min, un message est considéré comme trop en retard. |
| Fenêtres (vitesse, surchauffe, siphonnage, KPI) | 20 s | Le simulateur retarde certains messages jusqu'à 3 s. 20 s laisse de la marge sans retenir les fenêtres trop longtemps. |
| Corridor, livraison | 1 min | Les jointures doivent garder assez de positions pour couvrir le désordre. |

Les fenêtres sont en mode **`update`**. L'alerte part au micro-batch où le seuil est atteint, sans attendre la fermeture de la fenêtre. Comme la même fenêtre revient à chaque micro-batch suivant, l'`alert_id` est déterministe (règle, camion, début de fenêtre), et le `MERGE` comme l'upsert PostgreSQL ne gardent l'alerte qu'une fois.

L'alerte « arrêt prolongé » est datée au moment où le seuil de 2 minutes est franchi, et non au début de l'arrêt. C'est le moment où la situation devient anormale. Son identifiant reste fondé sur le début de l'arrêt, ce qui garantit qu'une même immobilisation ne donne qu'une alerte.

---

## 4. Exactly-once

| Étape | Mécanisme |
|---|---|
| Kafka → bronze, Kafka → silver | Offsets dans le checkpoint et puits Delta transactionnel |
| `foreachBatch` → Delta | `txnAppId` + `txnVersion = batch_id` : Delta ignore une version déjà écrite |
| `foreachBatch` → Delta gold (alertes) | `MERGE … WHEN NOT MATCHED THEN INSERT` sur `alert_id` |
| `foreachBatch` → PostgreSQL | Upsert sur une clé déterministe (`alert_id`, `camion_id`, `(partition, offset)`) |
| PostgreSQL → Kafka `alertes-flotte` | Outbox : insertion `publie = false`, publication, puis marquage |

Avec l'outbox, après un arrêt brutal survenu entre la publication et le marquage, une alerte peut être publiée deux fois avec la même clé. Le consommateur la dédoublonne. Le test de panne vérifie qu'en pratique, Kafka et PostgreSQL contiennent les mêmes alertes, sans doublon.

Les quatre requêtes d'alerte écrivent dans la même table Delta gold. Leurs `MERGE` sont sérialisés par un verrou, pour éviter les conflits de transactions concurrentes. Toutes ces requêtes tournent dans le même processus pilote.

---

## 5. Magasin d'état

**RocksDB était le choix prévu** : l'état hors du tas Java soulage le ramasse-miettes. Il a pourtant provoqué deux erreurs, avec Spark 3.5.3 :
- `AssertionError` dans `RocksDB.commit` avec le *changelog checkpointing* activé ;
- `FileNotFoundException` sur un fichier `.changelog` après sa désactivation, au redémarrage.

L'état est petit (150 camions, des fenêtres d'1 min), donc le magasin par défaut (HDFS, en mémoire et sauvegardé à chaque micro-batch) suffit. Sur une flotte de plusieurs dizaines de milliers de véhicules, il faudrait revenir à RocksDB, sur une version de Spark corrigée.

---

## 6. Entretien du lac Delta

Un fil d'entretien (`spark/app/maintenance.py`) passe toutes les 10 minutes sur bronze et silver :
1. `DELETE` des lignes de plus de 30 minutes ;
2. `OPTIMIZE` pour regrouper les petits fichiers, un par micro-batch ;
3. `VACUUM … RETAIN 1 HOURS` pour effacer physiquement les fichiers qui ne servent plus.

Ces commits de purge et de compactage ne doivent pas casser les lecteurs en flux. Les requêtes qui lisent bronze ou silver utilisent `skipChangeCommits`, ce qui leur fait ignorer les commits qui réécrivent des fichiers existants.

**Deux problèmes rencontrés :**
- **Sans `VACUUM`**, le disque se remplissait. L'`autoCompact` remplace les petits fichiers par de gros, mais les anciens restent sur le disque tant qu'aucun `VACUUM` ne passe : 1,6 Go en quelques heures, pour 5 Mo de données utiles.
- **Un `VACUUM RETAIN 0 HOURS`**, lancé à la main pendant que des requêtes gold étaient arrêtées, a effacé des fichiers qu'elles n'avaient pas encore lus. Au redémarrage : `FileNotFoundException`, et il a fallu reconstruire silver et gold depuis bronze. Le délai d'1 h laisse aux lecteurs le temps de rattraper leur retard. Après un arrêt plus long, l'entretien attend 10 minutes avant sa première passe.

La rétention de Kafka (6 h) reste supérieure à celle du lac. Après une panne de quelques heures, le pipeline repart donc des offsets de son checkpoint, sans perte.

---

## 7. Réglage des performances

La démarche a consisté à mesurer avant de changer quoi que ce soit.

1. **Décomposer la durée des micro-batchs.** Le listener enregistre `durationMs` pour chaque micro-batch. `addBatch`, c'est-à-dire l'écriture, occupait 95 % du temps.
2. **Vérifier le processeur et la mémoire.** Le conteneur Spark consommait près de 10 cœurs pour environ 1 000 lignes par micro-batch. Les tâches Spark n'en utilisaient qu'un en moyenne (API REST de l'interface Spark, `executors`). `top -H` montrait trois threads `G1 Conc` du ramasse-miettes à 40 % chacun, et la mémoire du pilote culminait à 1,33 Go sur 1,4 Go.
3. **Lire le plan des écritures d'alertes.** `ecrire_alertes` faisait un `collect()`, puis un `MERGE` à partir du même DataFrame, ce qui recalculait tout le micro-batch. Le `MERGE` part maintenant des lignes collectées (`createDataFrame(rows)`).

| Réglage | Avant | Après |
|---|---|---|
| Mémoire du pilote | 1 400 Mo | 1 800 Mo |
| Source de silver | table bronze | Kafka |
| `autoCompact` | activé | désactivé (`OPTIMIZE` périodique) |
| `MERGE` des alertes | recalcul du micro-batch | lignes déjà collectées |
| Parallélisme | `local[4]` | `local[6]` |
| Latence de détection | 110 à 186 s | 19 à 40 s |

**Goulot restant** : `silver_positions`, environ 13 s par micro-batch. Il fait deux écritures Delta (positions, rejets) et une insertion PostgreSQL. Pour le réduire, on pourrait écrire les rejets moins souvent, ou les écrire dans une requête séparée.

---

## 8. Une carte qui bouge

Au départ, la carte lisait `silver/positions` : un camion ne changeait de place que toutes les 13 à 16 s, au rythme des écritures de silver.
À l'échelle du pays (environ 1,2 km par pixel), il avançait de 3 ou 4 pixels d'un coup, puis semblait figé.

Trois corrections :
1. `gold_positions` lit Kafka directement, avec la même fonction de validation que silver (`_positions_validees`). Le dédoublonnage n'est pas nécessaire : l'upsert ne garde que la position la plus récente. La requête démarre aux derniers offsets (`latest`), car seule la position actuelle compte. Résultat : une position toutes les 3 à 4 s, vieille de 1 à 5 s.
2. Dans la page, chaque camion continue sur sa lancée entre deux relevés (extrapolation plafonnée à 10 s), puis glisse vers la position réelle à l'arrivée du relevé suivant.
3. Le simulateur accélère le déplacement ×60 (au lieu de ×15). Les vitesses publiées restent réelles (environ 80 km/h) et les règles n'en dépendent pas. Après une livraison, le camion reste 20 à 60 s à quai : la règle « livraison suspecte », qui regarde les 10 s suivantes, ne voit donc pas de fausse alerte.

## 9. Tableau de bord léger

Le tableau de bord est volontairement sans étape de construction front-end : un serveur FastAPI et une seule page HTML, avec Leaflet chargé depuis un CDN. L'image Docker ajoute environ 50 Mo. Le serveur ne fait que lire PostgreSQL, sa seule écriture est l'acquittement d'une alerte. La page interroge l'API toutes les 3 s : c'est assez, puisque les micro-batchs durent plusieurs secondes.
