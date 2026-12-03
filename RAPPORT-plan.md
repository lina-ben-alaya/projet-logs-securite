# Plan du rapport final (L7) + éléments de réponse aux 8 questions (§14)

> Les réponses ci-dessous sont des **pistes** : reformule-les avec vos propres mots et
> appuie chacune sur **vos** captures et **vos** mesures.

## Plan proposé

1. **Introduction** — contexte, objectifs (§1-2), périmètre et règles éthiques (tests confinés au labo).
2. **Dossier de conception (L1)**
   2.1 Architecture fonctionnelle (schéma) · 2.2 Schéma réseau, plan IP, flux autorisés
   2.3 Ressources réelles : CPU / RAM / disque / **versions** (`docker compose images`, `winver`, `lsb_release -a`)
   2.4 Choix du stockage : Cassandra, justification (tableau comparatif)
3. **Systèmes sources (L2)** — WEB01 (Apache, SSH, rsyslog), DC01 (AD DS, comptes, GPO d'audit, ID d'événements retenus, distinction succès/échec).
4. **Collecte et transport (L3)** — Filebeat, Winlogbeat, pipeline Logstash (schéma commun, tableau champ source → champ normalisé, traitement des champs manquants), Kafka (topic, partitions, rétention, commandes de vérification).
5. **Traitement Spark (L3)** — étapes du job, nettoyage, enrichissement, doublons, checkpoints.
6. **Règles de détection (L5)** — pour chaque règle : objectif, logique, seuil + justification, événements déclencheurs, capture de l'alerte, faux positifs possibles.
7. **Stockage Cassandra (L4)** — keyspace, tables, clés de partition / clustering justifiées, requêtes CQL + résultats, limites du modèle, relecture Spark.
8. **Visualisation (L6)** — index et mapping, dashboard, exemple d'investigation.
9. **Tests et mesures** — tableau T1-T7 avec preuves ; performance (événements traités, débit, latence de bout en bout, ressources) ; contrôle pertes/doublons.
10. **Réponses aux questions du §14**
11. **Limites et améliorations**
12. **Conclusion** · **Annexes** (configurations complètes commentées, procédure de redémarrage).

---

## Éléments de réponse aux questions du §14

**1. Pourquoi centraliser les journaux issus de systèmes différents ?**
Vue unique et chronologique d'un incident qui touche plusieurs machines (ex. scan Web puis
brute force AD par la même IP) ; corrélation impossible machine par machine ; conservation
hors de la machine attaquée (un attaquant efface les logs locaux) ; recherche et alertes
centralisées ; exigences de traçabilité/conformité.

**2. Différences entre un log Linux et un événement Windows/AD ?**
Linux : lignes de texte libre (syslog, format Apache), structure implicite → parsing par
expressions (grok) ; horodatage parfois sans année/fuseau (Ubuntu 22.04). Windows : événements
structurés (XML) avec un **ID numérique** (4624, 4625…), des champs nommés (`TargetUserName`,
`IpAddress`, `LogonType`, `Status`), journal binaire `.evtx`, dépend de la **stratégie d'audit**.

**3. Rôle de Filebeat/Winlogbeat, Logstash et Kafka ?**
Beats = agents légers de collecte à la source (suivi de position, renvoi en cas de coupure).
Logstash = parsing, normalisation vers un schéma commun, enrichissement, routage.
Kafka = bus de messages durable : tampon entre collecte et traitement, découplage, relecture
possible, absorbe les pics, plusieurs consommateurs.

**4. Quelles transformations Spark réalise-t-il ?**
Parsing JSON avec schéma, conversion des dates, remplacement des valeurs vides/« - », harmonisation
(minuscules, préfixe `::ffff:`), déduplication par `event_id` avec watermark, ajout de `categorie`
et recalcul de `severite`, calcul du jour de partition, agrégations fenêtrées pour les 4 règles,
écriture multi-destinations (Cassandra + ES) et métriques par batch.

**5. Pourquoi Cassandra ? Quelles analyses ce choix facilite-t-il ?**
Écritures continues rapides, requêtes ciblées par hôte/type/source + période en une seule
partition, upsert des alertes, déploiement simple. Facilite : investigation rapide « que s'est-il
passé sur dc01 entre 10 h et 11 h », historique d'une règle, consultation des alertes du jour.
Moins adapté aux analyses massives ad hoc → Spark relit Cassandra pour cela.

**6. Différence entre stockage principal et indexation Elasticsearch ?**
Cassandra = **référence durable** des données (source de vérité, modèle orienté requêtes connues,
rétention, réplication). Elasticsearch = **index de recherche** : texte libre, filtres sur n'importe
quel champ, agrégations pour les dashboards Kibana ; reconstructible à partir du stockage
principal ; n'est pas conçu pour être l'unique copie.

**7. Comment fonctionne une règle de détection ? Quels faux positifs ?**
Fenêtre temporelle + regroupement par clé (compte ou IP) + comptage + seuil (voir guide §5.3).
Faux positifs : R1 = utilisateur qui a oublié son mot de passe / ancien mot de passe enregistré
dans un service ou un lecteur réseau ; R2 = script d'administration mal configuré, IP NATée
partagée par plusieurs utilisateurs légitimes ; R3 = lien cassé très visité, robot d'indexation,
déploiement d'une nouvelle version du site ; R4 = utilisateur qui se trompe 3 fois puis réussit
(cas le plus fréquent !). Faux négatifs : attaque lente sous le seuil, attaque répartie sur
plusieurs IP (password spraying : 1 essai par compte), fenêtres fixes qui coupent une rafale en deux.

**8. Limites rencontrées et améliorations ?** (adapter à votre vécu)
Limites : mono-nœud partout (aucune tolérance aux pannes), sécurité Elasticsearch désactivée et
Kafka sans TLS (labo), seuils statiques, fenêtres fixes, R4 limitée à une fenêtre, pas de
GeoIP/réputation IP, ressources limitées du PC.
Améliorations : cluster Cassandra 3 nœuds RF=3, TLS + authentification (Kafka SASL, ES security),
fenêtres glissantes ou état personnalisé (`applyInPandasWithState`), seuils dynamiques (moyenne
+ écart-type par heure), enrichissement GeoIP, détection de password spraying (nb de comptes
distincts par IP), réponse automatique (blocage IP via fail2ban), Sysmon côté Windows.
