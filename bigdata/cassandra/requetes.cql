-- =====================================================================
--  Requêtes CQL de démonstration (livrable L4)
--  Exécution :  docker compose exec cassandra cqlsh
--               puis copier/coller, ou : cqlsh -f /schema/requetes.cql
--  >>> Remplacer '2026-11-20' par la date de vos tests. Les heures sont en UTC.
-- =====================================================================
USE security_logs;

-- 1) Recherche par HÔTE + PÉRIODE : activité de web01 entre 09h et 11h (UTC)
SELECT event_time, type_evenement, adresse_ip, utilisateur, http_status, url
FROM events_by_host_day
WHERE host = 'web01' AND day = '2026-11-20'
  AND event_time >= '2026-11-20 09:00:00+0000'
  AND event_time <  '2026-11-20 11:00:00+0000'
LIMIT 50;

-- 2) Recherche par HÔTE : derniers événements du contrôleur de domaine
SELECT event_time, event_code, type_evenement, utilisateur, adresse_ip, severite
FROM events_by_host_day
WHERE host = 'dc01' AND day = '2026-11-20'
LIMIT 20;

-- 3) Recherche par TYPE : tous les échecs d'authentification AD du jour
SELECT event_time, host, utilisateur, adresse_ip, event_code
FROM events_by_type_day
WHERE type_evenement = 'auth_failed' AND day = '2026-11-20';

-- 4) Recherche par TYPE : échecs SSH du jour
SELECT event_time, utilisateur, adresse_ip
FROM events_by_type_day
WHERE type_evenement = 'ssh_failed' AND day = '2026-11-20';

-- 5) Recherche par TYPE : comptes verrouillés
SELECT event_time, utilisateur, host
FROM events_by_type_day
WHERE type_evenement = 'account_lockout' AND day = '2026-11-20';

-- 6) Recherche par SOURCE : erreurs / accès Apache
SELECT event_time, adresse_ip, http_status, url
FROM events_by_source_day
WHERE source = 'apache_access' AND day = '2026-11-20'
LIMIT 50;

-- 7) Comptage par partition (agrégat autorisé car limité à UNE partition)
SELECT count(*) FROM events_by_type_day
WHERE type_evenement = 'http_client_error' AND day = '2026-11-20';

-- 8) Alertes du jour (les plus récentes d'abord)
SELECT alert_time, regle, severite, cle, nb_evenements, details
FROM alerts_by_day
WHERE day = '2026-11-20';

-- 9) Historique d'une règle
SELECT alert_time, cle, nb_evenements, adresses_ip, utilisateurs
FROM alerts_by_rule
WHERE regle = 'R2_SSH_BRUTE_FORCE'
LIMIT 20;

-- 10) Performance : nombre d'événements traités par micro-batch
SELECT batch_time, batch_id, nb_evenements
FROM batch_metrics
WHERE job = 'events'
LIMIT 30;

SELECT sum(nb_evenements) AS total_traites
FROM batch_metrics
WHERE job = 'events' AND batch_time >= '2026-11-20 00:00:00+0000';

-- =====================================================================
--  LIMITE DU MODÈLE (à montrer dans le rapport) :
--  la requête suivante est REFUSÉE car 'utilisateur' ne fait pas partie de
--  la clé de partition -> Cassandra devrait lire tout le cluster.
--
--  SELECT * FROM events_by_host_day WHERE utilisateur = 'alice';
--  -> InvalidRequest: ... use ALLOW FILTERING
--
--  Solutions : créer une table events_by_user_day, ou utiliser
--  Elasticsearch/Kibana (recherche libre) ou Spark (analyse batch).
-- =====================================================================
