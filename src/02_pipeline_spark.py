"""Pipeline Spark : donnees brutes (S3 raw) -> donnees nettoyees (silver) -> resultat final (gold).

Question : l'avantage de jouer a domicile existe-t-il en football international,
et a-t-il diminue depuis 1950 ?

Usage (depuis la racine du depot, dans le service vscode-pyspark d'Onyxia) :
    python3 src/02_pipeline_spark.py           # pipeline complet, ecrit sur S3 (mode overwrite)
    python3 src/02_pipeline_spark.py --bench   # meme calcul sans ecriture (mesure de temps)

Le pipeline est idempotent : chaque sortie est ecrasee (overwrite), on peut le relancer
autant de fois que necessaire avec le meme resultat.
"""
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BENCH = "--bench" in sys.argv
# Racine du projet : le bucket S3 Onyxia par defaut (surcharge possible pour un test local)
ROOT = os.environ.get("PROJECT_ROOT", f"s3a://{os.environ.get('KUBERNETES_NAMESPACE', '')}/project")
RAW, OUT = f"{ROOT}/raw", f"{ROOT}/processed"

t_start = time.time()
builder = (
    SparkSession.builder.appName("bigdata-project-football")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.ui.showConsoleProgress", "false")
    # Le pod vscode-pyspark est limite a 2000Mi (VS Code + JVM + Python) : un premier essai avec
    # la memoire par defaut a ete tue par Kubernetes (OOMKilled, exit 137). 3,8 Mo de donnees
    # tiennent largement dans 512 Mo de heap ; l'interface web Spark est coupee pour economiser.
    .config("spark.driver.memory", "512m")
    .config("spark.ui.enabled", "false")
)
if ROOT.startswith("s3a://"):
    # Acces au stockage S3 d'Onyxia (identifiants temporaires STS)
    builder = (
        builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
    )
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t_session = time.time()
print(f"Spark {spark.version} - source : {RAW}")

# ---------------------------------------------------------------- 1. Bronze (brut)
# Schema explicite, tout en texte : le typage est fait ensuite, ligne par ligne,
# pour pouvoir compter et isoler les valeurs invalides au lieu de faire echouer le job.
raw = spark.read.csv(
    f"{RAW}/results.csv",
    header=True,
    schema="date STRING, home_team STRING, away_team STRING, home_score STRING, "
    "away_score STRING, tournament STRING, city STRING, country STRING, neutral STRING",
)
former = spark.read.csv(
    f"{RAW}/former_names.csv",
    header=True,
    schema="current STRING, former STRING, start_date DATE, end_date DATE",
)

# ---------------------------------------------------------------- 2. Silver (nettoye)
typed = raw.select(
    F.expr("try_cast(trim(date) AS DATE)").alias("match_date"),
    F.trim("home_team").alias("home_team"),
    F.trim("away_team").alias("away_team"),
    F.expr("try_cast(trim(home_score) AS INT)").alias("home_score"),
    F.expr("try_cast(trim(away_score) AS INT)").alias("away_score"),
    F.trim("tournament").alias("tournament"),
    F.trim("city").alias("city"),
    F.trim("country").alias("country"),
    F.upper(F.trim("neutral")).alias("neutral_raw"),
)

# Regles de qualite : une ligne invalide part en quarantaine avec son motif
reject_reason = (
    F.when(F.col("match_date").isNull(), "date_invalide")
    .when(F.col("match_date") > F.current_date(), "match_futur")
    .when(F.col("home_score").isNull() | F.col("away_score").isNull(), "score_manquant")
    .when((F.col("home_score") < 0) | (F.col("away_score") < 0), "score_negatif")
    .when(F.col("neutral_raw").isNull() | ~F.col("neutral_raw").isin("TRUE", "FALSE"), "neutral_invalide")
    .when(
        F.col("home_team").isNull()
        | F.col("away_team").isNull()
        | (F.col("home_team") == F.col("away_team")),
        "equipe_invalide",
    )
)
checked = typed.withColumn("reject_reason", reject_reason).cache()
quarantine = checked.filter("reject_reason IS NOT NULL")
valid = (
    checked.filter("reject_reason IS NULL")
    .drop("reject_reason")
    .withColumn("neutral", F.col("neutral_raw") == "TRUE")
    .drop("neutral_raw")
)

# Doublons exacts (rejeu d'ingestion) : supprimes
deduplicated = valid.dropDuplicates()

# Pays renommes : la colonne country garde le nom historique (ex. Soviet Union),
# alors que les equipes portent le nom actuel (Russia). On harmonise avec former_names.csv.
silver = (
    deduplicated.alias("m")
    .join(
        F.broadcast(former.alias("f")),
        (F.col("m.country") == F.col("f.former"))
        & F.col("m.match_date").between(F.col("f.start_date"), F.col("f.end_date")),
        "left",
    )
    .select("m.*", F.coalesce(F.col("f.current"), F.col("m.country")).alias("country_current"))
    .withColumn("decade", (F.floor(F.year("match_date") / 10) * 10).cast("int"))
    .cache()
)

# ---------------------------------------------------------------- 3. Gold (resultat final)
gold = (
    silver.withColumn("venue", F.when(F.col("neutral"), "neutre").otherwise("domicile"))
    .groupBy("decade", "venue")
    .agg(
        F.count("*").alias("matches"),
        F.sum((F.col("home_score") > F.col("away_score")).cast("int")).alias("home_wins"),
        F.sum((F.col("home_score") == F.col("away_score")).cast("int")).alias("draws"),
        F.sum((F.col("home_score") < F.col("away_score")).cast("int")).alias("away_wins"),
        F.round(F.avg(F.col("home_score") - F.col("away_score")), 3).alias("avg_goal_diff"),
    )
    .withColumn("home_win_pct", F.round(100 * F.col("home_wins") / F.col("matches"), 2))
    .withColumn("draw_pct", F.round(100 * F.col("draws") / F.col("matches"), 2))
    .withColumn("away_win_pct", F.round(100 * F.col("away_wins") / F.col("matches"), 2))
    .orderBy("venue", "decade")
)

if BENCH:
    t0 = time.time()
    rows = gold.collect()
    print(f"BENCH spark lignes_gold={len(rows)} calcul_s={time.time() - t0:.2f} "
          f"total_avec_demarrage_s={time.time() - t_start:.2f}")
    spark.stop()
    sys.exit(0)

# ---------------------------------------------------------------- 4. Rapport qualite
n_raw = raw.count()
n_quarantine = quarantine.count()
n_valid = valid.count()
n_dedup = deduplicated.count()
n_same_key = (
    deduplicated.groupBy("match_date", "home_team", "away_team").count().filter("count > 1")
    .agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0]
)
n_renamed = silver.filter(F.col("country") != F.col("country_current")).count()
n_home_elsewhere = silver.filter(
    (~F.col("neutral")) & (F.col("home_team") != F.col("country_current"))
).count()
n_neutral = silver.filter("neutral").count()

dq = [
    ("lignes_brutes", n_raw, "lu"),
    ("quarantaine_total", n_quarantine, "exclu"),
    ("doublons_exacts", n_valid - n_dedup, "supprime"),
    ("meme_match_meme_jour_scores_differents", n_same_key, "conserve (2 matchs reels)"),
    ("pays_renommes_harmonises", n_renamed, "corrige (former_names.csv)"),
    ("equipe_locale_hors_de_son_pays_non_neutre", n_home_elsewhere, "conserve, signale"),
    ("matchs_terrain_neutre", n_neutral, "conserve, analyse a part"),
    ("lignes_silver", silver.count(), "sortie"),
]
for reason, n in quarantine.groupBy("reject_reason").count().collect():
    dq.append((f"quarantaine_{reason}", n, "exclu"))
dq_df = spark.createDataFrame(dq, "controle STRING, lignes LONG, traitement STRING")

print("\n=== Rapport qualite des donnees ===")
dq_df.show(truncate=False)
print("Exemples de pays renommes (colonne country historique -> nom actuel) :")
(silver.filter(F.col("country") != F.col("country_current"))
    .groupBy("country", "country_current").count().orderBy(F.desc("count")).show(5, truncate=False))

# ---------------------------------------------------------------- 5. Ecriture sur S3
silver.drop("decade").write.mode("overwrite").parquet(f"{OUT}/silver/matches")
quarantine.write.mode("overwrite").parquet(f"{OUT}/quarantine/matches")
gold.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/gold/home_advantage_by_decade")
dq_df.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/quality/dq_report")

print("=== Resultat final (gold) : issue des matchs par decennie ===")
gold.select("decade", "venue", "matches", "home_win_pct", "draw_pct", "away_win_pct", "avg_goal_diff") \
    .show(40, truncate=False)

print("=== Reponse a la question (depuis 1950) ===")
(silver.filter(F.col("decade") >= 1950)
    .withColumn("venue", F.when(F.col("neutral"), "neutre").otherwise("domicile"))
    .groupBy("venue")
    .agg(
        F.count("*").alias("matches"),
        F.round(100 * F.avg((F.col("home_score") > F.col("away_score")).cast("int")), 2).alias("home_win_pct"),
        F.round(100 * F.avg((F.col("home_score") < F.col("away_score")).cast("int")), 2).alias("away_win_pct"),
    ).orderBy("venue").show())

print(f"Ecrit dans {OUT}/ (silver, quarantine, gold, quality)")
print(f"Temps : demarrage Spark {t_session - t_start:.1f}s, pipeline {time.time() - t_session:.1f}s, "
      f"total {time.time() - t_start:.1f}s")
spark.stop()
