#!/usr/bin/env bash
set -euo pipefail

API="${API:-http://localhost:8000}"
FILE="${1:-examples/success.csv}"
FILENAME="$(basename "$FILE")"
SIZE="$(wc -c < "$FILE" | tr -d ' ')"

echo "Создаём сессию загрузки для $FILE ($SIZE байт)"
SESSION="$(curl -sS -X POST "$API/api/v1/uploads" \
  -H "Content-Type: application/json" \
  -d "{\"filename\":\"$FILENAME\",\"size_bytes\":$SIZE,\"content_type\":\"text/csv\"}")"
UPLOAD_ID="$(printf '%s' "$SESSION" | python -c "import json,sys; print(json.load(sys.stdin)['upload_id'])")"
echo "upload_id=$UPLOAD_ID"

PARTS="$(curl -sS -X POST "$API/api/v1/uploads/$UPLOAD_ID/parts" \
  -H "Content-Type: application/json" \
  -d '{"part_numbers":[1]}')"
URL="$(printf '%s' "$PARTS" | python -c "import json,sys; print(json.load(sys.stdin)['parts'][0]['url'])")"

echo "Загружаем часть 1 напрямую в MinIO"
HEADERS="$(mktemp)"
curl -sS -D "$HEADERS" -o /dev/null -X PUT "$URL" \
  -H "Content-Type: text/csv" \
  --upload-file "$FILE"
ETAG="$(awk -F': ' 'tolower($1)=="etag"{gsub("\r","",$2); print $2}' "$HEADERS" | tr -d '"')"
rm -f "$HEADERS"
echo "etag=$ETAG"

COMPLETE="$(curl -sS -X POST "$API/api/v1/uploads/$UPLOAD_ID/complete" \
  -H "Content-Type: application/json" \
  -d "{\"parts\":[{\"part_number\":1,\"etag\":\"$ETAG\"}]}")"
REPORT_ID="$(printf '%s' "$COMPLETE" | python -c "import json,sys; print(json.load(sys.stdin)['report_id'])")"
echo "report_id=$REPORT_ID"

echo "Ожидаем обработку"
for _ in $(seq 1 30); do
  REPORT="$(curl -sS "$API/api/v1/reports/$REPORT_ID")"
  STATUS="$(printf '%s' "$REPORT" | python -c "import json,sys; print(json.load(sys.stdin)['status'])")"
  echo "status=$STATUS"
  if [ "$STATUS" = "completed" ] || [ "$STATUS" = "failed" ]; then
    printf '%s\n' "$REPORT"
    exit 0
  fi
  sleep 1
done

echo "истекло время ожидания отчёта $REPORT_ID"
exit 1
