#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

topic=sentinel.telemetry.v1
broker=kafka:19092
configs=(
  cleanup.policy=delete
  retention.ms=604800000
  retention.bytes=268435456
  segment.bytes=67108864
  min.insync.replicas=1
)

kafka_topics() {
  timeout 60s docker compose exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$broker" "$@"
}

create_args=(--create --if-not-exists --topic "$topic" --partitions 3
  --replication-factor 1)
for config in "${configs[@]}"; do
  create_args+=(--config "$config")
done
kafka_topics "${create_args[@]}"

description=$(kafka_topics --describe --topic 'sentinel\.telemetry\.v1')
printf '%s\n' "$description"
summary=$(awk -F '\t' -v topic="$topic" '$1 == "Topic: " topic' <<< "$description")

if [[ -z "$summary" || "$summary" == *$'\n'* ||
      "$summary" == *$'\tMarkedForDeletion: true'* ]] ||
   ! grep -Fq $'\tPartitionCount: 3\t' <<< "$summary" ||
   ! grep -Fq $'\tReplicationFactor: 1\t' <<< "$summary"; then
  printf 'Unexpected partition or replication settings for %s\n' "$topic" >&2
  exit 1
fi

actual_configs=$(awk -F '\t' '{
  for (i = 1; i <= NF; i++) {
    if ($i ~ /^Configs: /) {
      sub(/^Configs: /, "", $i)
      print $i
    }
  }
}' <<< "$summary" | sed -E 's/,([[:alnum:]_.-]+=)/\n\1/g')

for config in "${configs[@]}"; do
  if ! grep -Fxq -- "$config" <<< "$actual_configs"; then
    printf 'Unexpected topic configuration: expected %s\n' "$config" >&2
    exit 1
  fi
done

printf 'Topic %s is ready.\n' "$topic"
