# Producer & Generator Beban (`KOP` — Bagian Troy)

Semua skrip membaca konfigurasi dari `.env` bila tersedia (tanpa perlu `python-dotenv`).

## Berkas
- `requirements.txt` — dependensi Python (`kafka-python-ng`).
- `env_utils.py` — loader `.env` ringan & validator kontrak 10 atribut.
- `validate_data.py` — verifikasi `menu.csv`, `transaksi.jsonl`, `tambahan.jsonl`, dan simulasi rekonsiliasi.
- `setup_kafka_topic.sh` — helper membuat topik `kopi_uji` (1 partisi) di container Kafka.
- `send_sample.py` — mengirim JSONL satu baris per pesan secara berurutan.
- `generator_beban.py` — generator beban otomatis (mendukung preset ramp-up 15 menit dan pencatatan laju aktual + daftar ID).

## Instalasi Dependensi
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt
```

## Urutan Pemakaian

### 1. Validasi Data & Rekonsiliasi Lokal (Tanpa Kafka)
```bash
python3 producer/validate_data.py
```

### 2. Siapkan Topik Kafka `kopi_uji` (1 Partisi)
```bash
chmod +x producer/setup_kafka_topic.sh
./producer/setup_kafka_topic.sh <nama_container_kafka> kopi_uji localhost:9092
```

### 3. Kirim 5 Pesan Uji Awal (`data/transaksi.jsonl`)
```bash
# Uji tanpa broker dulu
python3 producer/send_sample.py --dry-run

# Kirim sungguhan & simpan log
python3 producer/send_sample.py \
  --input data/transaksi.jsonl \
  --log-file logs/troy_producer_5_pesan.txt
```

### 4. Kirim Pesan Tambahan (`KOP-T005`, Uji Auto-Refresh Dashboard)
```bash
python3 producer/send_sample.py \
  --input data/tambahan.jsonl \
  --log-file logs/troy_producer_t005.txt
```

### 5. Uji Beban Streaming 15 Menit (`sesi = beban_01`, 10 → 50 → 100 msg/s)
```bash
python3 producer/generator_beban.py \
  --ramp-up \
  --sesi beban_01 \
  --rate-log logs/troy_generator_rate.csv
```

### 6. Uji Pemulihan Spark (`sesi = recovery_01`, Valid ID Unik)
```bash
python3 producer/generator_beban.py \
  --rate 10 --duration 180 \
  --sesi recovery_01 \
  --fail-prob 0.0 \
  --start-seq 200001 \
  --id-log logs/troy_recovery_ids.txt \
  --rate-log logs/troy_recovery_rate.csv
```
