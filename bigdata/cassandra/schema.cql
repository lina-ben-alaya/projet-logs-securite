-- =====================================================================
--  Schéma Cassandra — stockage principal (Option A du cahier des charges)
--
--  Principe Cassandra : UNE TABLE PAR REQUÊTE (dénormalisation).
--  Les mêmes événements sont donc écrits dans plusieurs tables, chacune
--  partitionnée selon le critère de recherche demandé :
--     - par hôte + période      -> events_by_host_day
--     - par type d'événement    -> events_by_type_day
--     - par source              -> events_by_source_day
--     - alertes par jour        -> alerts_by_day
--     - alertes par règle       -> alerts_by_rule
--
--  Clé de partition (host, day) : borne la taille d'une partition à
--  "un hôte pendant un jour" -> pas de partition géante qui grossit à l'infini.
--  Clés de clustering (event_time DESC, event_id) : tri chronologique inverse
--  (les plus récents d'abord) + event_id garantit l'unicité (deux événements
--  à la même milliseconde ne s'écrasent pas, un doublon s'écrase lui-même).
-- =====================================================================

CREATE KEYSPACE IF NOT EXISTS security_logs
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
  -- Labo mono-nœud : RF=1. En production : NetworkTopologyStrategy, RF=3.

USE security_logs;

-- ---------------------------------------------------------- ÉVÉNEMENTS
CREATE TABLE IF NOT EXISTS events_by_host_day (
  host            text,
  day             date,
  event_time      timestamp,
  event_id        text,
  source          text,
  systeme         text,
  type_evenement  text,
  categorie       text,
  utilisateur     text,
  adresse_ip      text,
  severite        text,
  event_code      text,
  http_status     int,
  url             text,
  message         text,
  ingest_time     timestamp,
  PRIMARY KEY ((host, day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND default_time_to_live = 7776000;   -- 90 jours de rétention

CREATE TABLE IF NOT EXISTS events_by_type_day (
  type_evenement  text,
  day             date,
  event_time      timestamp,
  event_id        text,
  host            text,
  source          text,
  systeme         text,
  categorie       text,
  utilisateur     text,
  adresse_ip      text,
  severite        text,
  event_code      text,
  http_status     int,
  url             text,
  message         text,
  ingest_time     timestamp,
  PRIMARY KEY ((type_evenement, day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND default_time_to_live = 7776000;

CREATE TABLE IF NOT EXISTS events_by_source_day (
  source          text,
  day             date,
  event_time      timestamp,
  event_id        text,
  host            text,
  systeme         text,
  type_evenement  text,
  categorie       text,
  utilisateur     text,
  adresse_ip      text,
  severite        text,
  event_code      text,
  http_status     int,
  url             text,
  message         text,
  ingest_time     timestamp,
  PRIMARY KEY ((source, day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND default_time_to_live = 7776000;

-- ------------------------------------------------------------- ALERTES
-- alert_time = début de la fenêtre de détection : valeur STABLE, donc une
-- alerte mise à jour (compteur qui augmente) écrase la même ligne (upsert).
CREATE TABLE IF NOT EXISTS alerts_by_day (
  day                  date,
  alert_time           timestamp,
  alert_id             text,
  regle                text,
  description          text,
  severite             text,
  cle                  text,
  nb_evenements        bigint,
  premiere_occurrence  timestamp,
  derniere_occurrence  timestamp,
  hosts                text,
  adresses_ip          text,
  utilisateurs         text,
  details              text,
  window_start         timestamp,
  window_end           timestamp,
  PRIMARY KEY ((day), alert_time, alert_id)
) WITH CLUSTERING ORDER BY (alert_time DESC, alert_id ASC);

CREATE TABLE IF NOT EXISTS alerts_by_rule (
  regle                text,
  alert_time           timestamp,
  alert_id             text,
  day                  date,
  description          text,
  severite             text,
  cle                  text,
  nb_evenements        bigint,
  premiere_occurrence  timestamp,
  derniere_occurrence  timestamp,
  hosts                text,
  adresses_ip          text,
  utilisateurs         text,
  details              text,
  window_start         timestamp,
  window_end           timestamp,
  PRIMARY KEY ((regle), alert_time, alert_id)
) WITH CLUSTERING ORDER BY (alert_time DESC, alert_id ASC);

-- ---------------------------------------------- MÉTRIQUES (performance)
CREATE TABLE IF NOT EXISTS batch_metrics (
  job            text,
  batch_time     timestamp,
  batch_id       bigint,
  nb_evenements  bigint,
  PRIMARY KEY ((job), batch_time, batch_id)
) WITH CLUSTERING ORDER BY (batch_time DESC, batch_id DESC);
