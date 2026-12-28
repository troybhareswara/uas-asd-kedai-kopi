#!/usr/bin/env bash
set -euo pipefail

# Menyiapkan topik Kafka kosong 1 partisi untuk uji urutan 5 pesan (Langkah 5).
# Pemakaian:
#   ./producer/setup_kafka_topic.sh <nama_container_kafka> [nama_topik] [bootstrap]
# Contoh:
#   ./producer/setup_kafka_topic.sh kafka kopi_uji localhost:9092

if [[ $# -lt 1 ]]; then
  echo "Pemakaian: $0 <nama_container_kafka> [nama_topik=kopi_uji] [bootstrap=localhost:9092]"
  exit 1
fi

KAFKA_CONTAINER="$1"
TOPIC="${2:-kopi_uji}"
BOOTSTRAP="${3:-localhost:9092}"

if docker exec "${KAFKA_CONTAINER}" test -x /opt/kafka/bin/kafka-topics.sh >/dev/null 2>&1; then
  TOPICS_CMD="/opt/kafka/bin/kafka-topics.sh"
  CONSUMER_CMD="/opt/kafka/bin/kafka-console-consumer.sh"
elif docker exec "${KAFKA_CONTAINER}" which kafka-topics.sh >/dev/null 2>&1; then
  TOPICS_CMD="kafka-topics.sh"
  CONSUMER_CMD="kafka-console-consumer.sh"
elif docker exec "${KAFKA_CONTAINER}" which kafka-topics >/dev/null 2>&1; then
  TOPICS_CMD="kafka-topics"
  CONSUMER_CMD="kafka-console-consumer"
else
  echo "[ERROR] Tidak menemukan kafka-topics.sh atau kafka-topics di container '${KAFKA_CONTAINER}'."
  exit 1
fi

echo "[1/2] Membuat topik '${TOPIC}' (1 partisi, replication factor 1) di ${BOOTSTRAP}..."
docker exec "${KAFKA_CONTAINER}" "${TOPICS_CMD}" \
  --bootstrap-server "${BOOTSTRAP}" \
  --create --if-not-exists \
  --topic "${TOPIC}" \
  --partitions 1 \
  --replication-factor 1

echo "[2/2] Detail topik:"
docker exec "${KAFKA_CONTAINER}" "${TOPICS_CMD}" \
  --bootstrap-server "${BOOTSTRAP}" \
  --describe \
  --topic "${TOPIC}"

cat <<EOF

Langkah berikutnya (buka konsumen uji di terminal terpisah):
  docker exec -it ${KAFKA_CONTAINER} ${CONSUMER_CMD} \\
    --bootstrap-server ${BOOTSTRAP} \\
    --topic ${TOPIC} --from-beginning \\
    --property print.offset=true

Simpan output konsumen ke logs/troy_kafka_5_pesan.txt setelah menjalankan:
  python3 producer/send_sample.py --input data/transaksi.jsonl --log-file logs/troy_producer_5_pesan.txt
EOF
