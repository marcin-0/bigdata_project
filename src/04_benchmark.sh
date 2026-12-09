#!/usr/bin/env bash
# Mesures pour justifier les choix techniques :
#  1. meme calcul (CSV brut sur S3 -> resultat par decennie) avec Spark puis DuckDB, 3 executions chacun
#  2. taille du stockage : CSV brut contre Parquet (silver)
# Usage : bash src/04_benchmark.sh   (apres 01 et 02)
set -euo pipefail
cd "$(dirname "$0")/.."
B="s3://${KUBERNETES_NAMESPACE:?}"
QUERY="SELECT (year(TRY_CAST(date AS DATE)) // 10) * 10 AS decade, neutral, count(*) AS matches,
  count(*) FILTER (WHERE TRY_CAST(home_score AS INT) > TRY_CAST(away_score AS INT)) AS home_wins
  FROM (SELECT DISTINCT * FROM read_csv('$B/project/raw/results.csv', header=true, all_varchar=true))
  WHERE TRY_CAST(home_score AS INT) >= 0 AND TRY_CAST(away_score AS INT) >= 0 GROUP BY ALL;"

echo "=== 1. Temps du meme calcul (secondes) ==="
for i in 1 2 3; do
  s=$(date +%s.%N); duckdb -c "$QUERY" > /dev/null; e=$(date +%s.%N)
  echo "duckdb  execution $i : $(awk "BEGIN{printf \"%.2f\", $e-$s}") s (processus complet)"
done
for i in 1 2 3; do
  s=$(date +%s.%N); out=$(python3 src/02_pipeline_spark.py --bench 2>/dev/null | grep BENCH); e=$(date +%s.%N)
  echo "spark   execution $i : $(awk "BEGIN{printf \"%.2f\", $e-$s}") s (processus complet) | $out"
done

echo "=== 2. Stockage : CSV brut contre Parquet ==="
aws s3 ls "$B/project/raw/results.csv" | awk '{print "CSV brut results.csv : " $3 " octets"}'
aws s3 ls "$B/project/processed/silver/matches/" --recursive --summarize \
  | awk '/Total Size/ {print "Parquet silver        : " $3 " octets"}'
