#!/usr/bin/env bash
# Ingestion : telecharge les donnees brutes (version figee par un commit du depot source)
# puis les depose telles quelles dans la zone raw du bucket S3 Onyxia.
# Usage : bash src/01_ingest_raw.sh            (DATA_REF=<sha> pour reproduire une version precise)
set -euo pipefail

BUCKET="${KUBERNETES_NAMESPACE:?variable KUBERNETES_NAMESPACE absente (lancer dans Onyxia)}"
SOURCE_REPO="https://github.com/martj42/international_results"
DATA_REF="${DATA_REF:-$(git ls-remote "$SOURCE_REPO" refs/heads/master | cut -f1)}"
RAW_DIR="data/raw"
FILES="results.csv former_names.csv"

echo "Source : $SOURCE_REPO @ $DATA_REF (licence CC0-1.0)"
mkdir -p "$RAW_DIR"
for f in $FILES; do
  curl -fsSL -o "$RAW_DIR/$f" "https://raw.githubusercontent.com/martj42/international_results/$DATA_REF/$f"
done

# Controle de la contrainte du sujet : taille totale brute entre 1 Mo et 5 Mo
TOTAL=$(cat "$RAW_DIR"/*.csv | wc -c)
echo "Taille totale brute : $TOTAL octets"
if [ "$TOTAL" -lt 1000000 ] || [ "$TOTAL" -gt 5000000 ]; then
  echo "ERREUR : taille hors de l'intervalle 1-5 Mo" >&2; exit 1
fi
wc -l "$RAW_DIR"/*.csv
sha256sum "$RAW_DIR"/*.csv

# Depot sur S3 (zone raw), avec la tracabilite en metadonnees de l'objet.
# Cles de metadonnees sans '_' : le proxy devant SeaweedFS (S3 d'Onyxia) supprime les en-tetes
# HTTP contenant un '_', ce qui casse la signature (erreur SignatureDoesNotMatch).
for f in $FILES; do
  aws s3 cp "$RAW_DIR/$f" "s3://$BUCKET/project/raw/$f" \
    --metadata "source=martj42-international_results,commit=$DATA_REF,license=CC0-1.0,downloaded=$(date +%F)"
done
aws s3 ls "s3://$BUCKET/project/raw/"
