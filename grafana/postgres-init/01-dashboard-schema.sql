-- Empty presentation tables make the provisioned dashboard safe before the
-- first publish. Spark JDBC replaces these snapshots from Hudi after each run.
CREATE TABLE IF NOT EXISTS silver_measurements (
  id_vehicule text, ts timestamp, temperature double precision,
  t_min double precision, t_max double precision, hors_plage boolean,
  porte_ouverte boolean, groupe_froid_actif boolean,
  lat double precision, lon double precision, type_produit text, date text,
  ingest_ts timestamp
);
CREATE TABLE IF NOT EXISTS gold_incidents (
  incident_id text, id_vehicule text, type_incident text,
  date_debut timestamp, date_fin timestamp, duree_incident double precision,
  temperature_min double precision, temperature_max double precision,
  latitude double precision, longitude double precision, statut text, date text
);
CREATE TABLE IF NOT EXISTS gold_kpis (
  date text, id_vehicule text, nombre_mesures bigint,
  nombre_incidents bigint, taux_conformite double precision
);
CREATE TABLE IF NOT EXISTS gold_risk (
  id_vehicule text, date_prediction date, score_risque double precision,
  classe_predite integer, niveau_risque text, version_modele text
);