# Framework Big Data - Projet final (ECE, Onyxia, groupe 6)

## Auteurs

SZYMANSKI Marcin - YESILTAS Edis

## Prérequis

- Un service Onyxia `vscode-pyspark` (image par défaut, Spark 4.3, Python 3, DuckDB et AWS CLI inclus, limite 2000Mi).
- Les variables `AWS_*` et `KUBERNETES_NAMESPACE` injectées par Onyxia (identifiants S3 temporaires).
- Un accès Internet sortant (GitHub) depuis le service.

## Dataset

| Nom | International football results from 1872 (Mart Jürisoo) |
|---|---|
| URL | https://github.com/martj42/international_results (`results.csv`, `former_names.csv`) |
| Licence | CC0-1.0 (domaine public) |
| Téléchargé le | 2026-12-09, version figée au commit `ca84241bb3eed854a1956a2fab442fe4daad40dd` |
| Taille brute | 3 778 272 octets (3,6 Mio) : `results.csv` 3 776 581 o (50 093 matchs), `former_names.csv` 1 691 o |

## Problème

L'avantage de jouer à domicile existe-t-il en football international, et a-t-il diminué depuis 1950 ?
On compare, par décennie, le taux de victoires de l'équipe qui reçoit avec celui des matchs joués sur terrain neutre.

## Chemins S3 (bucket `user-m-szymanski-ece`)

| Zone | Chemin |
|---|---|
| Brut | `s3://user-m-szymanski-ece/project/raw/` (`results.csv`, `former_names.csv`) |
| Nettoyé | `s3://user-m-szymanski-ece/project/processed/silver/matches/` (Parquet) |
| Quarantaine | `s3://user-m-szymanski-ece/project/processed/quarantine/matches/` |
| Résultat final | `s3://user-m-szymanski-ece/project/processed/gold/home_advantage_by_decade/` |
| Rapport qualité | `s3://user-m-szymanski-ece/project/processed/quality/dq_report/` |

## Reproduction

Dans le terminal du service `vscode-pyspark` :

```bash
git clone https://github.com/marcin-0/bigdata_project.git && cd bigdata_project
bash src/01_ingest_raw.sh                 # 1. téléchargement + contrôle 1-5 Mo + dépôt sur S3 (raw)
python3 src/02_pipeline_spark.py          # 2. Spark : raw -> silver + quarantaine -> gold + rapport qualité
duckdb -cmd "SET VARIABLE bucket = 's3://$KUBERNETES_NAMESPACE'" < src/03_verify_duckdb.sql  # 3. vérification
bash src/04_benchmark.sh                  # 4. mesures Spark vs DuckDB et CSV vs Parquet
```

- Version exacte des données : `DATA_REF=ca84241bb3eed854a1956a2fab442fe4daad40dd bash src/01_ingest_raw.sh`.
- Relance : chaque étape est idempotente (`cp` écrase les objets, Spark écrit en mode `overwrite`) ; en cas d'échec, relancer l'étape concernée puis les suivantes.
- `ExpiredToken` / `403` : les identifiants Onyxia ont expiré, redémarrer le service puis relancer.
- Pod tué (`OOMKilled`, exit 137) : la mémoire Spark est déjà limitée à 512m ; fermer les autres services Onyxia.
- Captures d'exécution : dossier `evidence/` (01 à 06). Pas de manifeste Kubernetes : voir `k8s/README.md`.

## Résultat principal

Depuis 1950, l'équipe qui reçoit gagne 50,70 % de ses matchs et en perd 26,06 % (33 969 matchs), contre 43,57 % / 33,55 % sur terrain neutre (12 788 matchs). L'avantage du terrain existe et reste stable (entre 49,2 % et 52,2 % de victoires par décennie). Vérification DuckDB : 30 lignes sur 30 identiques au résultat Spark. Détails dans le rapport (`rapport.pdf`).
