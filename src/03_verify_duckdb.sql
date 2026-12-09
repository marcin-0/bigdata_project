-- Verification independante du resultat final avec DuckDB.
-- On recalcule le resultat directement depuis le CSV BRUT stocke sur S3, sans utiliser
-- le code Spark ni ses donnees intermediaires, puis on compare avec la table gold de Spark.
-- Lancement : duckdb -cmd "SET VARIABLE bucket = 's3://$KUBERNETES_NAMESPACE'" < src/03_verify_duckdb.sql

.timer on

-- 1. Recalcul independant depuis le brut (memes regles metier, ecrites en SQL)
CREATE OR REPLACE TABLE recalcul AS
WITH brut AS (
    SELECT DISTINCT *
    FROM read_csv(getvariable('bucket') || '/project/raw/results.csv', header = true, all_varchar = true)
), propre AS (
    SELECT TRY_CAST(date AS DATE) AS jour,
           TRY_CAST(home_score AS INTEGER) AS buts_dom,
           TRY_CAST(away_score AS INTEGER) AS buts_ext,
           upper(trim(neutral)) AS neutre
    FROM brut
    WHERE TRY_CAST(date AS DATE) <= current_date
      AND TRY_CAST(home_score AS INTEGER) >= 0
      AND TRY_CAST(away_score AS INTEGER) >= 0
      AND upper(trim(neutral)) IN ('TRUE', 'FALSE')
      AND trim(home_team) <> trim(away_team)
)
SELECT (year(jour) // 10) * 10 AS decade,
       CASE neutre WHEN 'TRUE' THEN 'neutre' ELSE 'domicile' END AS venue,
       count(*) AS matches,
       count(*) FILTER (WHERE buts_dom > buts_ext) AS home_wins,
       count(*) FILTER (WHERE buts_dom = buts_ext) AS draws,
       count(*) FILTER (WHERE buts_dom < buts_ext) AS away_wins
FROM propre
GROUP BY ALL;

-- 2. Comparaison ligne a ligne avec la table gold produite par Spark
CREATE OR REPLACE TABLE spark_gold AS
SELECT * FROM read_parquet(getvariable('bucket') || '/project/processed/gold/home_advantage_by_decade/*.parquet');

SELECT count(*) AS lignes_comparees,
       count(*) FILTER (WHERE r.matches = g.matches AND r.home_wins = g.home_wins
                          AND r.draws = g.draws AND r.away_wins = g.away_wins) AS lignes_identiques,
       count(*) FILTER (WHERE r.decade IS NULL OR g.decade IS NULL OR r.matches <> g.matches
                          OR r.home_wins <> g.home_wins OR r.draws <> g.draws
                          OR r.away_wins <> g.away_wins) AS lignes_differentes
FROM recalcul r
FULL OUTER JOIN spark_gold g ON r.decade = g.decade AND r.venue = g.venue;

-- 3. Le chiffre cle de la reponse, calcule des deux cotes (depuis 1950)
SELECT 'DuckDB (brut)' AS source, venue, sum(matches) AS matches,
       round(100 * sum(home_wins) / sum(matches), 2) AS home_win_pct,
       round(100 * sum(away_wins) / sum(matches), 2) AS away_win_pct
FROM recalcul WHERE decade >= 1950 GROUP BY venue
UNION ALL
SELECT 'Spark (gold)', venue, sum(matches),
       round(100 * sum(home_wins) / sum(matches), 2),
       round(100 * sum(away_wins) / sum(matches), 2)
FROM spark_gold WHERE decade >= 1950 GROUP BY venue
ORDER BY venue, source;
