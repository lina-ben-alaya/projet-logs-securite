# Guide de réalisation de A à Z — Collecte et analyse Big Data des logs de sécurité

> Projet ISET Nabeul — Licence RSI 3 — Écosystème Big Data avancé (2026-2027)
> Ce guide suit **les 8 phases** du cahier des charges (§12). Chaque phase se termine par un
> **point de validation** et la liste des **captures d'écran** à prendre pour le rapport.

---

## Sommaire
0. [Vue d'ensemble et choix techniques](#0-vue-densemble-et-choix-techniques)
1. [Phase 1 — Conception (réseau, IP, choix du stockage)](#phase-1--conception)
2. [Phase 2 — Systèmes sources (WEB01 + DC01)](#phase-2--systèmes-sources)
3. [Phase 3 — Collecte (Filebeat, Winlogbeat, Logstash)](#phase-3--collecte)
4. [Phase 4 — Transport (Kafka)](#phase-4--transport-kafka)
5. [Phase 5 — Traitement (Spark Structured Streaming + règles)](#phase-5--traitement-spark)
6. [Phase 6 — Stockage (Cassandra)](#phase-6--stockage-cassandra)
7. [Phase 7 — Visualisation (Elasticsearch + Kibana)](#phase-7--visualisation)
8. [Phase 8 — Validation (tests T1-T7, mesures, démo)](#phase-8--validation)
9. [Dépannage](#9-dépannage)
10. [Répartition du travail en équipe et planning](#10-répartition-et-planning)

---

## 0. Vue d'ensemble et choix techniques

### Arborescence fournie

```
projet-logs-securite/
├── GUIDE.md                         ← ce guide
├── RAPPORT-plan.md                  ← plan du rapport + réponses aux 8 questions
├── bigdata/                         ← à copier sur BIGDATA01
│   ├── docker-compose.yml           Kafka, Logstash, Cassandra, Elasticsearch, Kibana, Spark
│   ├── setup-bigdata01.sh           Docker, sysctl, chrony, pare-feu
│   ├── run_job.sh                   lance un job Spark
│   ├── logstash/pipeline/security.conf   parsing + normalisation + sortie Kafka
│   ├── cassandra/schema.cql         keyspace + tables
│   ├── cassandra/requetes.cql       requêtes CQL de démonstration
│   ├── elasticsearch/setup-es-kibana.sh  mappings + vues Kibana
│   └── spark/streaming_job.py       nettoyage, enrichissement, 4 règles, écritures
│       spark/analyse_batch.py       relecture Cassandra + agrégations
├── sources/
│   ├── linux-web01/                 setup-web01.sh + filebeat.yml
│   └── windows-dc01/                3 scripts PowerShell + winlogbeat.yml
└── tests/scenarios-kali.sh          tests T1 à T6
```

### Les 4 machines virtuelles

| VM | Rôle | OS conseillé | vCPU | RAM | Disque |
|---|---|---|---|---|---|
| **DC01** | Contrôleur de domaine AD DS + DNS (obligatoire) | Windows Server 2022 (éval. 180 j) | 2 | 4 Go | 50 Go |
| **WEB01** | Serveur Web Apache + SSH (obligatoire) | Ubuntu Server 24.04 LTS | 1 | 2 Go | 20 Go |
| **BIGDATA01** | Pile Big Data en conteneurs Docker | Ubuntu Server 24.04 LTS | 4 | **10-12 Go** | 60 Go |
| **KALI** | Poste de test (pas un serveur) | Kali Linux | 1 | 2 Go | 25 Go |

> **PC trop juste en RAM ?** (< 16 Go) Le §10 autorise des conteneurs « selon les ressources » :
> lance BIGDATA01 seulement pendant les tests, éteins KALI quand tu n'en as pas besoin, ou
> fais tourner la pile Docker sur le PC d'un coéquipier. Si Elasticsearch/Kibana ne tiennent
> vraiment pas, le §3.2 permet une « variante simplifiée de visualisation » **à faire valider
> par l'enseignant**.

### Pourquoi Cassandra (et pas HDFS) — à reprendre dans le dossier de conception

| Besoin du projet | Cassandra | HDFS/Parquet |
|---|---|---|
| Écriture continue d'événements en flux (petites écritures fréquentes) | ✅ conçu pour ça (écritures très rapides) | ⚠️ problème des « petits fichiers » en streaming |
| Recherches ciblées : par période, hôte, source, type (§6 option A) | ✅ une table par requête, réponse en ms | ⚠️ scan de fichiers |
| Mise à jour d'une alerte (compteur qui augmente) | ✅ upsert natif sur la clé primaire | ❌ fichiers immuables |
| Déploiement en labo | ✅ 1 conteneur | ⚠️ NameNode + DataNode + YARN |
| Analyses massives sur l'historique | ⚠️ via Spark (connecteur) | ✅ point fort |

**Conclusion à écrire :** le besoin principal est l'investigation rapide d'événements récents
et le stockage d'alertes mises à jour en temps réel → Cassandra. Les analyses de lot restent
possibles en relisant Cassandra avec Spark (`analyse_batch.py`).

---

## Phase 1 — Conception

### 1.1 Réseau du laboratoire (VirtualBox ou VMware)

Chaque VM a **2 cartes réseau** :
- **Carte 1 — NAT** : accès Internet (installer les paquets). Peut être désactivée pendant les tests.
- **Carte 2 — Réseau privé hôte (Host-Only)** `192.168.56.0/24` : réseau isolé du labo.
  - VirtualBox : *Fichier > Outils > Gestionnaire de réseau > Host-only*, 192.168.56.1/24, **DHCP désactivé**.

### 1.2 Plan d'adressage (à mettre dans L1)

| Machine | Nom FQDN | IP | Ports ouverts (entrants) |
|---|---|---|---|
| Hôte (ton PC) | — | 192.168.56.1 | — |
| DC01 | dc01.lab.local | 192.168.56.10 | 53 DNS, 88 Kerberos, 389 LDAP, 445 SMB, 123 NTP |
| WEB01 | web01.lab.local | 192.168.56.20 | 22 SSH, 80 HTTP |
| BIGDATA01 | bigdata01.lab.local | 192.168.56.30 | 22 SSH, **5044** Beats, **5601** Kibana |
| KALI | kali.lab.local | 192.168.56.50 | aucun |

### 1.3 Flux autorisés (à mettre dans L1)

| De | Vers | Port | Usage |
|---|---|---|---|
| WEB01 (Filebeat) | BIGDATA01 | 5044/tcp | envoi des logs Linux |
| DC01 (Winlogbeat) | BIGDATA01 | 5044/tcp | envoi des journaux Windows |
| WEB01, BIGDATA01 | DC01 | 123/udp | synchronisation d'horloge |
| KALI | WEB01 | 22, 80/tcp | tests T1-T3, T6 |
| KALI | DC01 | 445/tcp | tests T4-T6 (authentification SMB) |
| Hôte | BIGDATA01 | 5601/tcp | consultation Kibana |
| *interne Docker* | logstash→kafka:9092, spark→kafka/cassandra:9042/elasticsearch:9200 | — | non exposés |

### 1.4 Schéma d'architecture
Reproduis le schéma de la §3.2 du cahier des charges (draw.io / diagrams.net) en ajoutant les
**IP, ports et noms de topic/tables/index** :
`security-logs` (Kafka) → `security_logs.*` (Cassandra) et `security-events` / `security-alerts` (ES).

✅ **Validation phase 1** : architecture + plan IP + choix Cassandra justifié → validés par l'enseignant.
📸 **Captures** : schéma d'architecture, schéma réseau, config du réseau Host-Only.

---

## Phase 2 — Systèmes sources

### 2.1 DC01 — Windows Server + Active Directory

1. Installer Windows Server 2022 (*Standard, Expérience de bureau*), mot de passe admin fictif.
2. Copier le dossier `sources/windows-dc01/` sur le serveur (dossier partagé VirtualBox ou clé ISO).
3. Ouvrir **PowerShell en administrateur** et exécuter `01-installer-adds.ps1` **section par section**
   (ne pas lancer le fichier entier : il y a 2 redémarrages) :
   - 1A : IP statique 192.168.56.10, DNS = 127.0.0.1 (adapter `$Carte` après `Get-NetAdapter`)
   - 1B : renommer en DC01 → redémarrage
   - 1C/1D : rôle AD DS + forêt **lab.local** (NetBIOS **LAB**) → redémarrage
   - 1E : DC01 devient la source de temps du labo
4. Exécuter `02-objets-lab-et-audit.ps1` :
   - OU `Lab`, groupes `GG_Lab_Utilisateurs` / `GG_Lab_Admins`, comptes **alice, bob, charlie, dave**
   - verrouillage après **5 échecs** (produit l'événement 4740)
   - stratégie d'**audit avancée** (succès + échecs). Fais-la aussi par **GPO** (chemin dans le
     script) pour la capture d'écran : c'est ce que l'enseignant attend.

**Comment distinguer réussite et échec (question du §5.2)** — par l'**ID d'événement** :

| ID | Signification | Champ utile |
|---|---|---|
| 4624 | Ouverture de session **réussie** | `TargetUserName`, `IpAddress`, `LogonType` |
| 4625 | Ouverture de session **échouée** | `Status`/`SubStatus` (0xC000006A = mauvais mot de passe, 0xC0000064 = compte inexistant, 0xC0000234 = compte verrouillé) |
| 4771 | Échec de pré-authentification **Kerberos** | `Status` 0x18 = mauvais mot de passe |
| 4740 | Compte **verrouillé** | `TargetUserName` |
| 4720/4726, 4728/4732/4756 | Gestion des comptes / groupes | — |

Test local : sur DC01, *Observateur d'événements > Journaux Windows > Sécurité* → filtrer sur 4624,4625.

### 2.2 WEB01 — Ubuntu + Apache

1. Installer Ubuntu Server 24.04 (cocher *OpenSSH server*).
2. IP statique avec netplan — `/etc/netplan/50-lab.yaml` (adapter le nom de carte, `ip a`) :
   ```yaml
   network:
     version: 2
     ethernets:
       enp0s8:
         addresses: [192.168.56.20/24]
         nameservers:
           addresses: [192.168.56.10]
           search: [lab.local]
   ```
   ```bash
   sudo netplan apply
   ```
3. Copier `sources/linux-web01/` puis :
   ```bash
   sudo bash setup-web01.sh
   ```
   ```bash
   sudo passwd labuser
   ```
   Le script installe Apache (+ 4 pages de test), SSH avec mot de passe, rsyslog, chrony
   (synchronisé sur DC01), **Filebeat 8.15.3** et ferme tout sauf 22/80.

**Test local** : depuis ton PC, ouvre `http://192.168.56.20`, puis :
```bash
sudo tail -n 5 /var/log/apache2/access.log /var/log/auth.log
```

### 2.3 KALI
IP statique 192.168.56.50, puis :
```bash
sudo apt update && sudo apt install -y sshpass smbclient curl
```

### 2.4 Horloges (exigence §10)
```bash
chronyc sources -v
```
Sur DC01 : `w32tm /query /status`. Les 3 serveurs doivent être à l'heure à la seconde près.

✅ **Validation phase 2** : logs visibles localement sur WEB01 et DC01, comptes de test créés.
📸 **Captures** : `Get-ADUser`, GPO d'audit, Observateur d'événements (4624/4625), page Apache, `tail` des logs.

---

## Phase 3 — Collecte

> Ordre conseillé : démarrer d'abord **BIGDATA01** (phase 4 §4.1) pour que Logstash écoute
> sur 5044, puis activer les agents.

### 3.1 Préparer BIGDATA01
Installer Ubuntu Server (IP 192.168.56.30), copier le dossier `bigdata/` dans `~/bigdata`, puis :
```bash
sudo bash ~/bigdata/setup-bigdata01.sh
```
Se déconnecter / reconnecter (groupe docker), puis démarrer la pile :
```bash
cd ~/bigdata && docker compose up -d
```
Premier lancement : ~3-5 min (téléchargement des images). Vérifier :
```bash
docker compose ps
```
`kafka`, `logstash`, `cassandra`, `elasticsearch`, `kibana`, `spark` doivent être *running/healthy* ;
`kafka-init` et `cassandra-init` doivent être *exited (0)* (ils ont créé le topic et les tables).

### 3.2 Logstash — ce que fait `security.conf`
1. **Entrée** `beats` sur 5044 (reçoit Filebeat et Winlogbeat).
2. **Identification** : Winlogbeat → `systeme=windows` ; Filebeat → `source = fields.log_type`.
3. **Parsing** par source :
   - `apache_access` : grok `COMBINEDAPACHELOG` → IP, URL, code HTTP ; 4xx = `http_client_error`, 5xx = `http_server_error`
   - `apache_error` : grok du format d'erreur Apache 2.4
   - `linux_auth` / `linux_syslog` : grok syslog (formats Ubuntu 22.04 **et** 24.04), puis SSH :
     `Failed …` → `ssh_failed`, `Accepted …` → `ssh_success`, `Invalid user` → `ssh_invalid_user`
   - `windows_security` : `event_code` ← `winlog.event_id`, `utilisateur` ← `TargetUserName`,
     `adresse_ip` ← `IpAddress` ; table de traduction ID → `type_evenement` + `severite`
4. **Normalisation** vers le schéma commun demandé au §5.3 :
   `timestamp, source, host, systeme, type_evenement, utilisateur, adresse_ip, message, severite`
   (+ `event_id` = empreinte SHA-256 pour repérer les doublons).
5. **Sortie** : topic Kafka `security-logs` (clé = host).

**Gestion des différences de format (à expliquer dans le rapport)** : Linux = texte libre à
parser avec des expressions grok ; Windows = événements déjà structurés (XML → champs
`winlog.event_data.*`). Logstash ramène les deux vers les mêmes noms de champs.

### 3.3 Vérifier la réception
```bash
docker compose logs -f logstash
```
Pour voir les événements normalisés en direct : décommenter la ligne `stdout { codec => rubydebug }`
dans `security.conf` (rechargement automatique), puis la recommenter.

Sur WEB01 :
```bash
sudo filebeat test output
```
Sur DC01 : lancer `03-installer-winlogbeat.ps1` (le `test output` doit afficher *OK*).

✅ **Validation phase 3** : événements reçus par Logstash depuis les 2 sources.
📸 **Captures** : `filebeat test output`, `winlogbeat test output`, `Get-Service winlogbeat`, un événement normalisé (rubydebug) Linux **et** Windows.

---

## Phase 4 — Transport (Kafka)

Kafka tourne en mode **KRaft** (sans ZooKeeper), 1 broker, topic `security-logs` à 3 partitions,
rétention 7 jours. Le topic est créé automatiquement par `kafka-init`.

Commandes de vérification (à mettre dans le rapport) :
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic security-logs
```
Consommer les messages en direct (Ctrl+C pour quitter) :
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic security-logs --from-beginning --max-messages 5
```
Nombre de messages par partition (offsets) :
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic security-logs
```
Après le lancement de Spark, le retard (lag) du consommateur :
```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe
```

**Pourquoi Kafka entre Logstash et Spark ?** Tampon durable : si Spark s'arrête, les
messages restent dans le topic (7 jours) et sont relus au redémarrage → pas de perte
(fiabilité §9) ; découplage producteurs/consommateurs ; plusieurs consommateurs possibles.

✅ **Validation phase 4** : messages consultables dans le topic.
📸 **Captures** : `--describe`, consumer avec des messages JSON Linux et Windows.

---

## Phase 5 — Traitement (Spark)

### 5.1 Lancer le job
D'abord créer les mappings Elasticsearch (une seule fois, **avant** Spark) :
```bash
cd ~/bigdata && bash elasticsearch/setup-es-kibana.sh
```
Puis lancer le streaming (laisser ce terminal ouvert, ou utiliser `tmux`) :
```bash
cd ~/bigdata && chmod +x run_job.sh && ./run_job.sh
```
Le 1er lancement télécharge 3 connecteurs (Kafka, Cassandra, Elasticsearch). Ensuite toutes
les 10 s tu dois voir `[events] batch N : X événement(s) écrit(s)`.

Spark UI (onglet *Structured Streaming* : débit, durée des batchs) via un tunnel SSH depuis ton PC :
```bash
ssh -L 4040:localhost:4040 user@192.168.56.30
```
puis `http://localhost:4040`.

### 5.2 Ce que fait `streaming_job.py` (à expliquer section par section)

| Étape | Code | Exigence §5.4 |
|---|---|---|
| Lecture | `readStream.format("kafka")`, `startingOffsets=earliest` | Consommer depuis Kafka |
| Parsing | `from_json(value, schema)` | Parser et convertir les champs |
| Dates | `to_timestamp(timestamp)`, sinon heure Kafka | Nettoyer les dates |
| Champs manquants | `''`, `'-'`, NULL → `inconnu` | Champs manquants |
| Formats | minuscules (host, utilisateur), `::ffff:` retiré des IP | Formats incohérents |
| Doublons | `withWatermark + dropDuplicates(event_id)` | Doublons éventuels |
| Enrichissement | `categorie` (authentification / web / gestion_comptes / systeme), `severite` recalculée | Source, catégorie, sévérité |
| Sorties | `foreachBatch` → 3 tables Cassandra + index ES + métriques | Écrire vers le stockage |

### 5.3 Les 4 règles de détection (livrable L5)

| Règle | Logique (fenêtre fixe) | Seuil | Clé | Sévérité | Test |
|---|---|---|---|---|---|
| **R1_AD_BRUTE_FORCE** | échecs AD (4625/4771) pour un même compte | ≥ 5 en 2 min | utilisateur | high | `t6-ad` |
| **R2_SSH_BRUTE_FORCE** | `ssh_failed` depuis une même IP | ≥ 5 en 1 min | adresse_ip | high | `t6-ssh` |
| **R3_HTTP_ERROR_SPIKE** | réponses HTTP ≥ 400 depuis une même IP | ≥ 20 en 1 min | adresse_ip | medium | `t6-http` |
| **R4_SUCCESS_AFTER_FAILURES** | ≥ 3 échecs **puis** un succès (AD ou SSH) pour un même compte | 5 min | utilisateur | critical | `t6-r4` |

Fonctionnement technique : `groupBy(window(event_time, durée), clé).agg(count…)` + filtre sur
le seuil, en mode **update** : l'alerte apparaît dès que le seuil est franchi. Son `alert_id`
est déterministe (règle + clé + début de fenêtre) : si le compteur augmente, la **même** alerte
est mise à jour dans Cassandra et Elasticsearch (pas de doublons d'alertes).

Pour des démos plus rapides tu peux baisser les seuils en haut du fichier (`R1_SEUIL`, …).

✅ **Validation phase 5** : événements transformés et alertes affichées dans la console.
📸 **Captures** : console Spark (batchs + `*** ALERTE …`), Spark UI onglet Structured Streaming.

---

## Phase 6 — Stockage (Cassandra)

Le keyspace `security_logs` est créé par `cassandra-init` (fichier `schema.cql`).

```bash
docker compose exec cassandra cqlsh -e "DESCRIBE KEYSPACE security_logs"
```
Ouvrir un shell CQL interactif, puis copier les requêtes de `cassandra/requetes.cql` (remplacer la date) :
```bash
docker compose exec cassandra cqlsh
```

### Justifier les clés (attendu explicitement au §6)
- **Clé de partition `(host, day)`** : toutes les données d'un hôte pour un jour sont sur le même
  nœud → la requête « activité de web01 aujourd'hui entre 9 h et 11 h » lit **une seule partition**.
  Ajouter `day` évite qu'une partition grossisse indéfiniment (« partition chaude »).
- **Clustering `event_time DESC, event_id`** : tri chronologique inverse dans la partition
  (les plus récents d'abord, filtres de plage `>=` / `<` possibles) ; `event_id` rend la ligne
  unique (deux événements à la même milliseconde ne s'écrasent pas, un doublon s'écrase lui-même).
- **Une table par requête** : `events_by_host_day`, `events_by_type_day`, `events_by_source_day`
  → dénormalisation assumée (même donnée écrite 3 fois) : c'est le modèle Cassandra.

### Limites à présenter
- Impossible de filtrer sur un champ hors clé (ex. `utilisateur`) sans `ALLOW FILTERING` → montrer l'erreur (fin de `requetes.cql`).
- Pas de jointure ni de `GROUP BY` libre → ces analyses se font avec Spark (`analyse_batch.py`) ou Kibana.
- Écritures multipliées par le nombre de tables ; RF=1 en labo = aucune tolérance aux pannes.
- TTL de 90 jours : les données expirent automatiquement.

Relecture analytique avec Spark (agrégations par hôte, type, top IP, alertes par règle, doublons) :
```bash
./run_job.sh analyse_batch.py
```

✅ **Validation phase 6** : données relues et requêtées.
📸 **Captures** : `DESCRIBE`, 4-5 requêtes CQL avec résultats, sortie de `analyse_batch.py`, l'erreur ALLOW FILTERING.

---

## Phase 7 — Visualisation

Kibana : `http://192.168.56.30:5601`. Les vues de données **Événements de sécurité** et
**Alertes de sécurité** sont créées par `setup-es-kibana.sh`.

Vérifier le mapping (§7) :
```bash
curl -s localhost:9200/security-events/_mapping?pretty | head -40
```
Compter les documents :
```bash
curl -s localhost:9200/security-events/_count; curl -s localhost:9200/security-alerts/_count
```

### Construire le tableau de bord (Kibana > Analytics > Dashboards > Créer)
Ajouter des visualisations **Lens** :
1. **Volume d'événements dans le temps** — barres empilées, X = `event_time`, ventilé par `host`.
2. **Répartition par machine / source** — anneau sur `source` (ou `host`).
3. **Échecs d'authentification** — barres, filtre `type_evenement : (auth_failed or ssh_failed)`, ventilé par `utilisateur` (top 10).
4. **Top IP en échec** — tableau `adresse_ip` × nombre, même filtre.
5. **Codes HTTP** — barres sur `http_status`, filtre `categorie : web`.
6. **Alertes** — vue *Alertes de sécurité* : tableau `alert_time, regle, cle, nb_evenements, severite`, + métrique « nombre d'alertes » par `regle`.
7. **Comptes verrouillés** — métrique, filtre `type_evenement : account_lockout`.

Ajouter en haut du dashboard des **contrôles** (*Controls*) sur `host`, `severite`,
`type_evenement` → répond à « filtres sur les échecs d'authentification et les alertes ».
Enregistrer sous **« SOC — Sécurité du laboratoire »**.

### Exemple d'investigation (à présenter, §7)
1. Le panneau Alertes montre `R2_SSH_BRUTE_FORCE`, clé `192.168.56.50`.
2. Clic sur l'IP → filtre appliqué à tout le dashboard : on voit aussi des erreurs 404 en
   rafale (R3) depuis la même IP → **reconnaissance Web + brute force SSH** par la même source.
3. *Discover* : `adresse_ip : "192.168.56.50"` → chronologie détaillée, comptes ciblés (`labuser`).
4. Vérifier s'il y a un `ssh_success` après les échecs (R4) → compromission ou pas.
5. Confirmer dans Cassandra (stockage de référence) avec `events_by_type_day` / `alerts_by_rule`.
6. Conclusion + recommandation (fail2ban, clés SSH uniquement, blocage de l'IP).

✅ **Validation phase 7** : recherche et visualisation fonctionnelles.
📸 **Captures** : mapping, Discover, dashboard complet, étapes de l'investigation.

---

## Phase 8 — Validation

### 8.1 Exécuter les scénarios (depuis KALI)
```bash
chmod +x scenarios-kali.sh && ./scenarios-kali.sh t1
```
Puis `t2`, `t3`, `t4`, `t5`, `t6-ssh`, `t6-http`, `t6-r4`, `t6-ad` (ou `tout`). Après `t6-ad`,
déverrouiller charlie sur DC01 : `Unlock-ADAccount charlie`.

Remplis ce tableau pour le rapport (preuves = captures) :

| Test | Action | Preuve dans la chaîne | Résultat |
|---|---|---|---|
| T1 | `t1` | Kibana : `source:apache_access and http_status:200` | ✅/❌ |
| T2 | `t2` | `url:"/page-inexistante-test-T2"` → 404, `http_client_error` | |
| T3 | `t3` | `type_evenement:ssh_failed` depuis 192.168.56.50 | |
| T4 | `t4` | `event_code:4625` utilisateur alice | |
| T5 | `t5` | `event_code:4624` alice — différent du 4625 | |
| T6 | `t6-*` | 4 alertes R1-R4 dans `alerts_by_day` et Kibana | |
| T7 | voir ci-dessous | mêmes données relues après redémarrage | |

### 8.2 T7 — Persistance et reprise
1. Noter le nombre de lignes : `SELECT count(*) FROM events_by_type_day WHERE type_evenement='ssh_failed' AND day='…';`
2. Arrêter Spark (Ctrl+C), générer quelques événements pendant l'arrêt (`t1`).
3. Redémarrer toute la pile :
   ```bash
   docker compose restart
   ```
   puis relancer `./run_job.sh`.
4. Les anciennes données sont toujours là (volumes Docker) **et** les événements produits
   pendant l'arrêt sont traités (Kafka + **checkpoints** Spark dans `/opt/checkpoints`) → ni perte ni doublon.

### 8.3 Mesures de performance (§9)
- Nombre d'événements traités : requête `batch_metrics` (`requetes.cql` n°10).
- Débit : Spark UI → *Structured Streaming* → *Input Rate / Process Rate*.
- Test de charge simple depuis KALI (~2 000 requêtes) :
  ```bash
  for i in $(seq 1 2000); do curl -s -o /dev/null http://192.168.56.20/; done
  ```
  Comparer : lignes dans access.log ↔ messages Kafka (`kafka-get-offsets`) ↔ lignes Cassandra ↔ `_count` ES → **identifier pertes ou doublons**.
- Ressources : `docker stats --no-stream` (CPU/RAM par composant) → à mettre dans le rapport avec les versions.

### 8.4 Démonstration orale (L8) — déroulé conseillé (10 min)
1. Montrer l'architecture (30 s).
2. Lancer `./scenarios-kali.sh t6-ssh` en direct.
3. Montrer la ligne dans `/var/log/auth.log` de WEB01 → message JSON dans Kafka (consumer)
   → `*** ALERTE R2 ***` dans la console Spark → ligne dans `alerts_by_rule` (CQL) → alerte dans Kibana.
4. Refaire la même chose côté Windows avec `t6-r4` (4625 ×3 puis 4624 → R4 critical).
5. Montrer l'investigation sur le dashboard.

### Procédure de redémarrage complète (reproductibilité §9)
1. Démarrer DC01, puis WEB01, puis BIGDATA01.
2. Sur BIGDATA01 :
   ```bash
   cd ~/bigdata && docker compose up -d && docker compose ps
   ```
3. Puis :
   ```bash
   ./run_job.sh
   ```
4. Vérifier les agents : `systemctl status filebeat` (WEB01), `Get-Service winlogbeat` (DC01).

Remise à zéro **totale** (efface toutes les données !) : `docker compose down -v`.

---

## 9. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| Elasticsearch redémarre en boucle | `vm.max_map_count` trop bas / RAM | relancer `setup-bigdata01.sh`, vérifier `free -h` |
| `filebeat test output` échoue | pare-feu / Logstash pas démarré | `docker compose ps`, `sudo ufw status`, `nc -zv 192.168.56.30 5044` |
| Rien d'auth.log n'arrive | rsyslog absent | `sudo apt install rsyslog`, `ls -l /var/log/auth.log` |
| Pas de 4625 sur DC01 | audit non activé | `auditpol /get /category:*`, `gpupdate /force` |
| SSH ne loggue pas les échecs de mot de passe | auth par mot de passe désactivée | vérifier `/etc/ssh/sshd_config.d/01-lab.conf`, `sudo sshd -T \| grep passwordauth` |
| Tag `_grok_…_echec` dans les événements | format de ligne différent | tester le motif sur Kibana > Dev Tools > *Grok Debugger* |
| Spark : `ClassNotFound … kafka/cassandra` | connecteurs non téléchargés | accès Internet de BIGDATA01, relancer `run_job.sh` |
| Spark : erreur Cassandra « column not found » | schéma pas créé | `docker compose logs cassandra-init`, relancer `docker compose up cassandra-init` |
| Aucune alerte | seuil non atteint dans la fenêtre / horloges décalées | relancer le test plus vite, vérifier `chronyc sources`, baisser le seuil |
| Événements Windows avec 1 h d'écart | fuseau horaire | tout est stocké en **UTC** : régler le fuseau Kibana (*Paramètres avancés > dateFormat:tz*) |
| Spark re-traite tout depuis le début | checkpoints effacés (`down -v`) | normal ; les écritures sont idempotentes (mêmes id) |

---

## 10. Répartition et planning

Chaque membre doit maîtriser l'ensemble (§15), mais on peut répartir ainsi :

| Membre | Responsabilité principale |
|---|---|
| A | DC01 : AD DS, comptes, GPO d'audit, Winlogbeat, tests T4-T5 |
| B | WEB01 : Apache, SSH, Filebeat, tests T1-T3 ; réseau et horloges |
| C | BIGDATA01 : Docker, Logstash, Kafka, Cassandra (schéma + CQL) |
| D | Spark (règles), Elasticsearch/Kibana (dashboard), tests T6-T7, mesures |

Planning indicatif (6 semaines) :

| Semaine | Travail | Livrable |
|---|---|---|
| S1 | Phase 1 : conception, réseau, VMs créées | L1 |
| S2 | Phase 2 : DC01 + WEB01 opérationnels | L2 |
| S3 | Phases 3-4 : agents, Logstash, Kafka | L3 (partie) |
| S4 | Phase 5 : Spark + règles | L3, L5 |
| S5 | Phases 6-7 : Cassandra, Kibana | L4, L6 |
| S6 | Phase 8 : tests, mesures, rapport, répétition de la démo | L7, L8 |

Barème (§13) — où se trouvent les points :
installation des 2 serveurs **15** · collecte/normalisation **15** · Logstash+Kafka **15** ·
**Spark + règles 20** · stockage + justification **15** · dashboards **10** · tests/rapport/démo **10**.
