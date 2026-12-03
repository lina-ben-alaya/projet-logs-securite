# Collecte, centralisation et analyse Big Data des logs de sécurité

Plateforme Big Data qui collecte les journaux d'un **serveur Web Linux** et d'un
**contrôleur de domaine Active Directory**, les normalise, les transporte, les
analyse en temps réel, applique des **règles de détection** et affiche des
**alertes** dans un tableau de bord.

> Projet académique — ISET de Nabeul, Licence RSI 3 — Module « Écosystème Big Data avancé » (2026-2027).

---

## Architecture

```
  Kali (tests)                                             ┌─> Cassandra (stockage principal)
       │                                                   │
  WEB01 (Linux)  ─ Filebeat  ─┐                            │
                              ├─> Logstash ─> Kafka ─> Spark Structured Streaming
  DC01 (Windows/AD) ─ Winlogbeat ┘   :5044   security-logs │
                                                           └─> Elasticsearch ─> Kibana (:5601)
```

| Étape | Composant | Rôle |
|-------|-----------|------|
| Collecte | **Filebeat** / **Winlogbeat** | lire les journaux à la source |
| Normalisation | **Logstash** | ramener Linux et Windows à un schéma commun |
| Transport | **Apache Kafka** | tampon durable (topic `security-logs`) |
| Traitement | **Spark Structured Streaming** | nettoyage, enrichissement, 4 règles de détection |
| Stockage | **Apache Cassandra** | stockage principal, une table par requête |
| Indexation | **Elasticsearch** | recherche libre |
| Visualisation | **Kibana** | tableau de bord SOC |

Les schémas détaillés sont dans [`schemas/`](schemas/).

## Règles de détection

| Règle | Détection | Seuil |
|-------|-----------|-------|
| **R1_AD_BRUTE_FORCE** | échecs d'authentification AD sur un même compte | ≥ 5 en 2 min |
| **R2_SSH_BRUTE_FORCE** | échecs SSH depuis une même IP | ≥ 5 en 1 min |
| **R3_HTTP_ERROR_SPIKE** | erreurs HTTP 4xx/5xx depuis une même IP | ≥ 20 en 1 min |
| **R4_SUCCESS_AFTER_FAILURES** | connexion réussie après plusieurs échecs | ≥ 3 échecs + 1 succès en 5 min |

## Arborescence

```
projet-logs-securite/
├── GUIDE.md                       Guide de réalisation de A à Z (8 phases)
├── RAPPORT-plan.md                Plan du rapport + réponses aux questions
├── COMMANDES_DEMO_JURY.txt        Aide-mémoire des commandes de démonstration
├── bigdata/                       À déployer sur le serveur Big Data (Docker)
│   ├── docker-compose.yml         Kafka, Logstash, Cassandra, Elasticsearch, Kibana, Spark
│   ├── setup-bigdata01.sh         Préparation de l'hôte (Docker, sysctl, pare-feu)
│   ├── run_job.sh                 Lancement d'un job Spark
│   ├── logstash/pipeline/         Pipeline de normalisation + sortie Kafka
│   ├── cassandra/                 schema.cql + requetes.cql
│   ├── spark/                     streaming_job.py (règles) + analyse_batch.py
│   ├── elasticsearch/             Mappings et vues de données
│   └── kibana/                    Export du tableau de bord SOC
├── sources/
│   ├── linux-web01/               Filebeat + installation du serveur Web
│   └── windows-dc01/              Active Directory, audit, Winlogbeat
├── tests/                         Scénarios de test depuis Kali
├── schemas/                       Schémas d'architecture et réseau
└── rapport/                       Rapport final (Word + PDF)
```

## Démarrage rapide

Sur le serveur Big Data (Ubuntu + Docker), dans `bigdata/` :

```bash
docker compose up -d                       # démarre toute la pile
bash elasticsearch/setup-es-kibana.sh      # mappings + vues Kibana
bash run_job.sh                            # lance le traitement Spark
```

Le [`GUIDE.md`](GUIDE.md) décrit l'installation complète des quatre machines,
phase par phase.

## Versions

Kafka 3.8.1 · Logstash / Elasticsearch / Kibana / Beats 8.15.3 ·
Spark 3.5.3 · Cassandra 4.1 · Ubuntu Server 24.04 · Windows Server 2022.

## Remarques

- Projet destiné à un **laboratoire isolé**. La sécurité d'Elasticsearch et de
  Kafka est désactivée volontairement ; à activer pour toute autre utilisation.
- Les comptes et mots de passe sont **fictifs** et saisis à l'exécution ; aucun
  secret n'est stocké dans le dépôt.
- Les tests d'attaque ne doivent viser que des machines autorisées du laboratoire.
