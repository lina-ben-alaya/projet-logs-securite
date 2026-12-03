#!/usr/bin/env bash
# =====================================================================
#  Crée les modèles d'index Elasticsearch (mapping des champs) et les
#  vues de données Kibana. À lancer AVANT le premier démarrage du job Spark
#  (sinon Elasticsearch devine les types tout seul).
#  Usage (sur BIGDATA01) :  bash elasticsearch/setup-es-kibana.sh
# =====================================================================
set -euo pipefail
ES=http://localhost:9200
KB=http://localhost:5601

echo ">> Attente d'Elasticsearch..."
until curl -s "$ES/_cluster/health" | grep -qE '"status":"(green|yellow)"'; do sleep 5; done

echo ">> Modèle d'index security-events"
curl -s -X PUT "$ES/_index_template/security-events" -H 'Content-Type: application/json' -d @- <<'EOF'
{
  "index_patterns": ["security-events*"],
  "template": {
    "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
    "mappings": {
      "properties": {
        "event_id":       { "type": "keyword" },
        "event_time":     { "type": "date" },
        "ingest_time":    { "type": "date" },
        "host":           { "type": "keyword" },
        "source":         { "type": "keyword" },
        "systeme":        { "type": "keyword" },
        "type_evenement": { "type": "keyword" },
        "categorie":      { "type": "keyword" },
        "utilisateur":    { "type": "keyword" },
        "adresse_ip":     { "type": "keyword" },
        "severite":       { "type": "keyword" },
        "event_code":     { "type": "keyword" },
        "http_status":    { "type": "integer" },
        "url":            { "type": "keyword" },
        "message":        { "type": "text" }
      }
    }
  }
}
EOF
echo

echo ">> Modèle d'index security-alerts"
curl -s -X PUT "$ES/_index_template/security-alerts" -H 'Content-Type: application/json' -d @- <<'EOF'
{
  "index_patterns": ["security-alerts*"],
  "template": {
    "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
    "mappings": {
      "properties": {
        "alert_id":            { "type": "keyword" },
        "alert_time":          { "type": "date" },
        "regle":               { "type": "keyword" },
        "description":         { "type": "text" },
        "severite":            { "type": "keyword" },
        "cle":                 { "type": "keyword" },
        "nb_evenements":       { "type": "long" },
        "premiere_occurrence": { "type": "date" },
        "derniere_occurrence": { "type": "date" },
        "hosts":               { "type": "keyword" },
        "adresses_ip":         { "type": "keyword" },
        "utilisateurs":        { "type": "keyword" },
        "details":             { "type": "text" },
        "window_start":        { "type": "date" },
        "window_end":          { "type": "date" }
      }
    }
  }
}
EOF
echo

echo ">> Attente de Kibana..."
until curl -s "$KB/api/status" | grep -q '"level":"available"'; do sleep 5; done

echo ">> Vues de données Kibana"
curl -s -X POST "$KB/api/data_views/data_view" -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"data_view":{"id":"security-events","title":"security-events*","name":"Événements de sécurité","timeFieldName":"event_time"}}'
echo
curl -s -X POST "$KB/api/data_views/data_view" -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"data_view":{"id":"security-alerts","title":"security-alerts*","name":"Alertes de sécurité","timeFieldName":"alert_time"}}'
echo
echo ">> Terminé. Vérification : curl -s $ES/_index_template/security-events | head"
