"""
=====================================================================
 streaming_job.py — Spark Structured Streaming (livrables L3 + L5)

 Kafka (topic security-logs)
   -> parsing JSON + nettoyage (dates, champs manquants, formats, doublons)
   -> enrichissement (catégorie, sévérité)
   -> écriture des ÉVÉNEMENTS : Cassandra (3 tables) + Elasticsearch (security-events)
   -> 4 RÈGLES DE DÉTECTION -> ALERTES : Cassandra (2 tables) + Elasticsearch (security-alerts)

 Lancement : ./run_job.sh   (depuis le dossier bigdata/)
=====================================================================
"""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# ------------------------------------------------------------------ Paramètres
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "security-logs")
ES_NODES = os.getenv("ES_NODES", "elasticsearch")
KEYSPACE = "security_logs"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/checkpoints")
TRIGGER = "10 seconds"          # un micro-batch toutes les 10 s
WATERMARK = "5 minutes"         # tolérance aux événements en retard

# Seuils des règles (à justifier dans le rapport, faciles à ajuster pour les tests)
R1_SEUIL, R1_FENETRE = 5, "2 minutes"    # échecs AD pour un même compte
R2_SEUIL, R2_FENETRE = 5, "1 minute"     # échecs SSH depuis une même IP
R3_SEUIL, R3_FENETRE = 20, "1 minute"    # erreurs HTTP 4xx/5xx depuis une même IP
R4_ECHECS, R4_FENETRE = 3, "5 minutes"   # succès après N échecs pour un même compte

spark = (SparkSession.builder
         .appName("security-logs-streaming")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ------------------------------------------- 1. Lecture Kafka + parsing JSON
# Schéma commun produit par Logstash (voir logstash/pipeline/security.conf)
schema = StructType([
    StructField("timestamp", StringType()),
    StructField("source", StringType()),
    StructField("host", StringType()),
    StructField("systeme", StringType()),
    StructField("type_evenement", StringType()),
    StructField("utilisateur", StringType()),
    StructField("adresse_ip", StringType()),
    StructField("message", StringType()),
    StructField("severite", StringType()),
    StructField("event_id", StringType()),
    StructField("event_code", StringType()),
    StructField("http_status", IntegerType()),
    StructField("url", StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", KAFKA_TOPIC)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                  F.col("timestamp").alias("kafka_time"))
          .select("e.*", "kafka_time"))


# ------------------------------------------------------- 2. Nettoyage
def vide_vers_null(nom):
    """'' , '-' et espaces -> NULL (formats incohérents entre Linux et Windows)."""
    c = F.trim(F.col(nom))
    return F.when(c.isNull() | (c == "") | (c == "-"), F.lit(None)).otherwise(c)


t = F.col("type_evenement")

clean = (parsed
         # Date : timestamp de l'événement, sinon date d'arrivée dans Kafka
         .withColumn("event_time", F.coalesce(F.to_timestamp("timestamp"), F.col("kafka_time")))
         # Identifiant unique : fourni par Logstash, sinon recalculé
         .withColumn("event_id", F.coalesce(
             vide_vers_null("event_id"),
             F.sha2(F.concat_ws("|", "host", "timestamp", "message"), 256)))
         # Champs manquants -> valeurs explicites + harmonisation de la casse
         .withColumn("host", F.lower(F.coalesce(vide_vers_null("host"), F.lit("inconnu"))))
         .withColumn("source", F.coalesce(vide_vers_null("source"), F.lit("inconnue")))
         .withColumn("systeme", F.lower(F.coalesce(vide_vers_null("systeme"), F.lit("inconnu"))))
         .withColumn("type_evenement", F.lower(F.coalesce(vide_vers_null("type_evenement"), F.lit("autre"))))
         .withColumn("utilisateur", F.lower(F.coalesce(vide_vers_null("utilisateur"), F.lit("inconnu"))))
         .withColumn("adresse_ip", F.regexp_replace(
             F.coalesce(vide_vers_null("adresse_ip"), F.lit("inconnue")), "^::ffff:", ""))
         .withColumn("message", F.coalesce(F.col("message"), F.lit("")))
         .withColumn("url", vide_vers_null("url"))
         .withColumn("event_code", vide_vers_null("event_code"))
         # ------------------------------------------------ 3. Enrichissement
         .withColumn("categorie",
                     F.when(t.isin("auth_success", "auth_failed", "ssh_success",
                                   "ssh_failed", "ssh_invalid_user"), "authentification")
                      .when(t.isin("account_lockout", "account_unlock", "user_created",
                                   "user_deleted", "group_member_added"), "gestion_comptes")
                      .when(t.startswith("http_"), "web")
                      .otherwise("systeme"))
         .withColumn("severite",
                     F.when(t.isin("account_lockout", "group_member_added"), "high")
                      .when(t.isin("auth_failed", "ssh_failed", "http_server_error",
                                   "user_created", "user_deleted"), "medium")
                      .when(t.isin("ssh_invalid_user", "http_client_error", "sudo"), "low")
                      .otherwise(F.lower(F.coalesce(vide_vers_null("severite"), F.lit("info")))))
         .withColumn("day", F.to_date("event_time"))
         .withColumn("ingest_time", F.current_timestamp())
         .filter(F.col("event_time").isNotNull())
         .drop("timestamp", "kafka_time"))

# Suppression des doublons (même event_id) dans la limite du watermark
events = (clean
          .withWatermark("event_time", WATERMARK)
          .dropDuplicates(["event_id", "event_time"]))

EVENT_COLS = ["event_id", "event_time", "day", "host", "source", "systeme", "type_evenement",
              "categorie", "utilisateur", "adresse_ip", "severite", "event_code",
              "http_status", "url", "message", "ingest_time"]

ALERT_COLS = ["alert_id", "day", "alert_time", "regle", "description", "severite", "cle",
              "nb_evenements", "premiere_occurrence", "derniere_occurrence", "hosts",
              "adresses_ip", "utilisateurs", "details", "window_start", "window_end"]


# ---------------------------------------------------------- Fonctions d'écriture
def ecrire_cassandra(df, table):
    (df.write.format("org.apache.spark.sql.cassandra")
       .options(keyspace=KEYSPACE, table=table)
       .mode("append").save())


def ecrire_es(df, index, id_col, colonnes_dates):
    # Dates en texte ISO-8601 UTC : mapping Elasticsearch sans ambiguïté
    for c in colonnes_dates:
        df = df.withColumn(c, F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
    (df.drop("day").write.format("org.elasticsearch.spark.sql")
       .option("es.nodes", ES_NODES)
       .option("es.port", "9200")
       .option("es.nodes.wan.only", "true")
       .option("es.mapping.id", id_col)          # même id => écrasement, pas de doublon
       .mode("append")
       .save(index))


def ecrire_metrique(job, batch_id, n):
    m = (spark.createDataFrame([(job, int(batch_id), int(n))],
                               "job string, batch_id long, nb_evenements long")
         .withColumn("batch_time", F.current_timestamp()))
    ecrire_cassandra(m, "batch_metrics")


def traiter_evenements(batch_df, batch_id):
    batch_df = batch_df.select(*EVENT_COLS).persist()
    n = batch_df.count()
    if n > 0:
        ecrire_cassandra(batch_df, "events_by_host_day")
        ecrire_cassandra(batch_df, "events_by_type_day")
        ecrire_cassandra(batch_df, "events_by_source_day")
        ecrire_es(batch_df, "security-events", "event_id", ["event_time", "ingest_time"])
    ecrire_metrique("events", batch_id, n)
    print(f"[events] batch {batch_id} : {n} événement(s) écrit(s)", flush=True)
    batch_df.unpersist()


def traiter_alertes(nom_regle):
    def _traiter(batch_df, batch_id):
        batch_df = batch_df.select(*ALERT_COLS).persist()
        n = batch_df.count()
        if n > 0:
            ecrire_cassandra(batch_df, "alerts_by_day")
            ecrire_cassandra(batch_df, "alerts_by_rule")
            ecrire_es(batch_df, "security-alerts", "alert_id",
                      ["alert_time", "premiere_occurrence", "derniere_occurrence",
                       "window_start", "window_end"])
            print(f"\n*** ALERTE {nom_regle} (batch {batch_id}) ***", flush=True)
            batch_df.select("regle", "cle", "nb_evenements", "window_start", "details") \
                    .show(truncate=False)
        ecrire_metrique(nom_regle, batch_id, n)
        batch_df.unpersist()
    return _traiter


# ------------------------------------------------- 4. Règles de détection
base = clean.withWatermark("event_time", WATERMARK)


def agregats_communs():
    return [
        F.count("*").alias("nb_evenements"),
        F.min("event_time").alias("premiere_occurrence"),
        F.max("event_time").alias("derniere_occurrence"),
        F.concat_ws(",", F.collect_set("host")).alias("hosts"),
        F.concat_ws(",", F.collect_set("adresse_ip")).alias("adresses_ip"),
        F.concat_ws(",", F.collect_set("utilisateur")).alias("utilisateurs"),
    ]


def en_alerte(df, regle, description, severite, cle_col, details):
    """Met les agrégats au format commun d'alerte. alert_id est déterministe
    (règle + clé + début de fenêtre) => chaque mise à jour écrase la même alerte."""
    return df.select(
        F.sha2(F.concat_ws("|", F.lit(regle), F.col(cle_col),
                           F.col("window.start").cast("string")), 256).alias("alert_id"),
        F.to_date(F.col("window.start")).alias("day"),
        F.col("window.start").alias("alert_time"),
        F.lit(regle).alias("regle"),
        F.lit(description).alias("description"),
        F.lit(severite).alias("severite"),
        F.col(cle_col).alias("cle"),
        "nb_evenements", "premiere_occurrence", "derniere_occurrence",
        "hosts", "adresses_ip", "utilisateurs",
        details.alias("details"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
    )


# R1 — Brute force / password spraying AD : >= 5 échecs pour un même compte en 2 min
r1 = en_alerte(
    base.filter((F.col("systeme") == "windows") & (F.col("type_evenement") == "auth_failed"))
        .groupBy(F.window("event_time", R1_FENETRE), F.col("utilisateur"))
        .agg(*agregats_communs())
        .filter(F.col("nb_evenements") >= R1_SEUIL),
    "R1_AD_BRUTE_FORCE",
    f"Au moins {R1_SEUIL} échecs d'authentification AD pour un même compte en {R1_FENETRE}",
    "high", "utilisateur",
    F.concat(F.lit(f"seuil={R1_SEUIL} echecs="), F.col("nb_evenements").cast("string")))

# R2 — Brute force SSH : >= 5 échecs SSH depuis une même IP en 1 min
r2 = en_alerte(
    base.filter(F.col("type_evenement") == "ssh_failed")
        .groupBy(F.window("event_time", R2_FENETRE), F.col("adresse_ip"))
        .agg(*agregats_communs())
        .filter(F.col("nb_evenements") >= R2_SEUIL),
    "R2_SSH_BRUTE_FORCE",
    f"Au moins {R2_SEUIL} échecs SSH depuis une même adresse IP en {R2_FENETRE}",
    "high", "adresse_ip",
    F.concat(F.lit(f"seuil={R2_SEUIL} echecs="), F.col("nb_evenements").cast("string")))

# R3 — Hausse inhabituelle d'erreurs HTTP (scan de répertoires) : >= 20 réponses 4xx/5xx par IP en 1 min
r3 = en_alerte(
    base.filter((F.col("categorie") == "web") & (F.col("http_status") >= 400))
        .groupBy(F.window("event_time", R3_FENETRE), F.col("adresse_ip"))
        .agg(*agregats_communs(),
             F.sum(F.when(F.col("http_status") == 404, 1).otherwise(0)).alias("nb_404"))
        .filter(F.col("nb_evenements") >= R3_SEUIL),
    "R3_HTTP_ERROR_SPIKE",
    f"Au moins {R3_SEUIL} erreurs HTTP (4xx/5xx) depuis une même IP en {R3_FENETRE}",
    "medium", "adresse_ip",
    F.concat(F.lit("erreurs="), F.col("nb_evenements").cast("string"),
             F.lit(" dont_404="), F.col("nb_404").cast("string")))

# R4 — Connexion réussie après plusieurs échecs (AD ou SSH) pour un même compte en 5 min
echec = F.col("type_evenement").isin("auth_failed", "ssh_failed")
succes = F.col("type_evenement").isin("auth_success", "ssh_success")
r4 = en_alerte(
    base.filter((echec | succes) & (F.col("utilisateur") != "inconnu"))
        .groupBy(F.window("event_time", R4_FENETRE), F.col("utilisateur"))
        .agg(*agregats_communs(),
             F.sum(F.when(echec, 1).otherwise(0)).alias("nb_echecs"),
             F.sum(F.when(succes, 1).otherwise(0)).alias("nb_succes"),
             F.min(F.when(echec, F.col("event_time"))).alias("premier_echec"),
             F.max(F.when(succes, F.col("event_time"))).alias("dernier_succes"))
        .filter((F.col("nb_echecs") >= R4_ECHECS) & (F.col("nb_succes") >= 1)
                & (F.col("dernier_succes") > F.col("premier_echec"))),
    "R4_SUCCESS_AFTER_FAILURES",
    f"Connexion réussie après au moins {R4_ECHECS} échecs pour un même compte en {R4_FENETRE}",
    "critical", "utilisateur",
    F.concat(F.lit("echecs="), F.col("nb_echecs").cast("string"),
             F.lit(" succes="), F.col("nb_succes").cast("string")))


# ------------------------------------------------- 5. Démarrage des requêtes
def demarrer(df, nom, fonction, mode):
    return (df.writeStream
            .queryName(nom)
            .outputMode(mode)
            .foreachBatch(fonction)
            .option("checkpointLocation", f"{CHECKPOINT_DIR}/{nom}")
            .trigger(processingTime=TRIGGER)
            .start())


demarrer(events, "events", traiter_evenements, "append")
for nom, df in [("R1_AD_BRUTE_FORCE", r1), ("R2_SSH_BRUTE_FORCE", r2),
                ("R3_HTTP_ERROR_SPIKE", r3), ("R4_SUCCESS_AFTER_FAILURES", r4)]:
    # "update" : l'alerte est émise dès que le seuil est franchi, puis mise à jour
    demarrer(df, nom, traiter_alertes(nom), "update")

print("Pipeline démarré : 1 flux d'événements + 4 règles. Ctrl+C pour arrêter.", flush=True)
spark.streams.awaitAnyTermination()
