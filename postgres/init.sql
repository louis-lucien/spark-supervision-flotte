-- Couche de service : tables écrites par Spark (foreachBatch), lues par le tableau de bord.
CREATE TABLE alertes (
  alert_id        TEXT PRIMARY KEY,          -- déterministe : un micro-batch rejoué ne crée pas de doublon
  regle           TEXT NOT NULL,
  gravite         TEXT NOT NULL,
  camion_id       TEXT NOT NULL,
  mission_id      TEXT,
  route_id        TEXT,
  heure_evenement TIMESTAMPTZ NOT NULL,
  details         TEXT,
  lat             DOUBLE PRECISION,
  lon             DOUBLE PRECISION,
  detectee_le     TIMESTAMPTZ NOT NULL DEFAULT now(),
  publie          BOOLEAN NOT NULL DEFAULT false   -- motif outbox : publiée sur Kafka ?
);
CREATE INDEX alertes_camion_idx ON alertes (regle, camion_id, heure_evenement);
CREATE INDEX alertes_outbox_idx ON alertes (detectee_le) WHERE NOT publie;

CREATE TABLE traitement_alertes (           -- géré par le tableau de bord
  alert_id     TEXT PRIMARY KEY,
  operateur    TEXT NOT NULL,
  commentaire  TEXT,
  acquittee_le TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE positions (                    -- dernière position connue de chaque camion
  camion_id     TEXT PRIMARY KEY,
  chauffeur     TEXT,
  mission_id    TEXT,
  route_id      TEXT,
  heure         TIMESTAMPTZ NOT NULL,
  lat           DOUBLE PRECISION NOT NULL,
  lon           DOUBLE PRECISION NOT NULL,
  vitesse_kmh   DOUBLE PRECISION,
  carburant_pct DOUBLE PRECISION,
  temp_moteur_c DOUBLE PRECISION,
  maj_le        TIMESTAMPTZ NOT NULL
);

CREATE TABLE kpi_minute (
  debut_minute  TIMESTAMPTZ NOT NULL,
  route_id      TEXT NOT NULL,
  camions       BIGINT NOT NULL,
  releves       BIGINT NOT NULL,
  vitesse_moy   DOUBLE PRECISION,
  km_estimes    DOUBLE PRECISION,
  releves_exces BIGINT NOT NULL,
  PRIMARY KEY (debut_minute, route_id)
);

CREATE TABLE rejets (
  src_partition INT NOT NULL,
  src_offset    BIGINT NOT NULL,
  msg_id        TEXT,
  motif         TEXT NOT NULL,
  recu_le       TIMESTAMPTZ,
  PRIMARY KEY (src_partition, src_offset)
);

CREATE TABLE progression (                  -- une ligne par micro-batch et par requête (StreamingQueryListener)
  requete          TEXT NOT NULL,
  run_id           TEXT NOT NULL,
  batch_id         BIGINT NOT NULL,
  heure            TIMESTAMPTZ NOT NULL,
  lignes_entree    BIGINT,
  entree_par_s     DOUBLE PRECISION,
  traite_par_s     DOUBLE PRECISION,
  duree_ms         BIGINT,
  watermark        TIMESTAMPTZ,
  lignes_etat      BIGINT,
  ecartees_retard  BIGINT,
  doublons_ecartes BIGINT,
  details          JSONB,
  PRIMARY KEY (requete, run_id, batch_id)
);
CREATE INDEX progression_heure_idx ON progression (requete, heure DESC);

CREATE VIEW latence_detection AS
SELECT regle, count(*) AS alertes,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM detectee_le - heure_evenement))::numeric, 2) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM detectee_le - heure_evenement))::numeric, 2) AS p95_s
FROM alertes GROUP BY regle;
