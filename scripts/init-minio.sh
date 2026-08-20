#!/bin/sh
set -eu

i=0
until mc alias set local http://minio:9000 "$MINIO_ACCESS_KEY" "$MINIO_SECRET_KEY"; do
  i=$((i + 1))
  if [ "$i" -gt 30 ]; then
    echo "MinIO недоступен"
    exit 1
  fi
  sleep 2
done

mc mb --ignore-existing "local/$MINIO_BUCKET"
mc version enable "local/$MINIO_BUCKET" || true
mc anonymous set none "local/$MINIO_BUCKET"
mc cors set "local/$MINIO_BUCKET" /minio-cors.json \
  || mc cors import "local/$MINIO_BUCKET" /minio-cors.json \
  || true

echo "Бакет MinIO $MINIO_BUCKET готов"
