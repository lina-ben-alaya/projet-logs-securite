"""
analyse_batch.py — Relecture des données stockées dans Cassandra avec Spark
(analyses de lot pour le rapport : volumes, top IP, alertes).

Lancement : ./run_job.sh analyse_batch.py
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("security-logs-analyse")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def table(nom):
    return (spark.read.format("org.apache.spark.sql.cassandra")
            .options(keyspace="security_logs", table=nom).load())


ev = table("events_by_host_day")
al = table("alerts_by_day")

print("\n=== Volume total d'événements stockés ===")
print(ev.count())

print("\n=== Événements par jour / hôte / source ===")
ev.groupBy("day", "host", "source").count().orderBy("day", "host", "source").show(50, False)

print("\n=== Répartition par type d'événement ===")
ev.groupBy("categorie", "type_evenement").count().orderBy(F.desc("count")).show(50, False)

print("\n=== Top 10 IP en échec d'authentification (SSH + AD) ===")
(ev.filter(F.col("type_evenement").isin("ssh_failed", "auth_failed"))
   .groupBy("adresse_ip").count().orderBy(F.desc("count")).show(10, False))

print("\n=== Top 10 URL en erreur 404 ===")
(ev.filter(F.col("http_status") == 404)
   .groupBy("url").count().orderBy(F.desc("count")).show(10, False))

print("\n=== Événements par heure (activité) ===")
(ev.groupBy(F.date_trunc("hour", "event_time").alias("heure"), "host").count()
   .orderBy("heure").show(48, False))

print("\n=== Alertes par règle ===")
al.groupBy("regle", "severite").count().orderBy("regle").show(truncate=False)

print("\n=== Détection des doublons (event_id présents plusieurs fois) ===")
ev.groupBy("event_id").count().filter("count > 1").show(5, False)

spark.stop()
