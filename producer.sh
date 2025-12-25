#!/usr/bin/env bash
TOPIC="system_logs"

while true; do
  TS=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  HOST="srv$((RANDOM % 3 + 1))"

  r=$((RANDOM % 3))
  if [ "$r" -eq 0 ]; then LEVEL="INFO"
  elif [ "$r" -eq 1 ]; then LEVEL="WARN"
  else LEVEL="ERROR"
  fi

  r=$((RANDOM % 4))
  if [ "$r" -eq 0 ]; then SERVICE="auth"
  elif [ "$r" -eq 1 ]; then SERVICE="gateway"
  elif [ "$r" -eq 2 ]; then SERVICE="catalog"
  else SERVICE="payment"
  fi

  if [ $((RANDOM % 2)) -eq 0 ]; then STATUS=200; else STATUS=500; fi
  RT=$((50 + RANDOM % 900))

  printf '{"ts":"%s","host":"%s","level":"%s","service":"%s","status":%d,"responseTimeMs":%d}\n' \
    "$TS" "$HOST" "$LEVEL" "$SERVICE" "$STATUS" "$RT"

  sleep 1
done | kafka-console-producer --broker-list kafka:9092 --topic "$TOPIC"
