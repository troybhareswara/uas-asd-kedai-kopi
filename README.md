# Analisis Data Transaksi Real-Time — Kedai Kopi (`KOP`)

Proyek akhir mata kuliah **Analitik dan Skalabilitas Data**: pipeline streaming transaksi real-time dari generator Python → Apache Kafka → Spark Structured Streaming → Apache Iceberg (MinIO) → ClickHouse → Dashboard (Metabase / Apache Superset).

## Studi Kasus & Tujuan Bisnis
- **Usaha:** Kedai Kopi (`KOP`)
- **Satuan utama:** `gelas` (bilangan bulat positif)
- **Pertanyaan pemilik:**
  1. Pada jam/menit berapa pesanan kopi susu paling banyak?
  2. Menu mana yang menghasilkan volume unit vs pendapatan tertinggi?
  3. Bagaimana perbandingan performa Gerai A dan Gerai B?
  4. Berapa persentase pembayaran gagal (khususnya `QRIS`) dan kapan perlu peringatan operasional?

## Struktur Repositori
```text
.
├── .env.example              # Template variabel lingkungan (tanpa password asli)
├── config/                   # Letakkan compose.yaml / docker-compose.yml praktikum di sini
├── data/
│   ├── menu.csv              # Tabel referensi menu & harga satuan (M01, M02)
│   ├── transaksi.jsonl       # 5 pesan uji awal (sesi: latihan)
│   └── tambahan.jsonl        # 1 pesan uji auto-refresh dashboard (KOP-T005)
├── producer/                 # [Troy] Producer 5 pesan & generator beban otomatis
├── spark/                    # [Nada] Streaming Bronze, Silver, Gold, Rejected, recovery
├── clickhouse/               # [Theo] DDL ReplacingMergeTree, 5 kueri, benchmark 1 juta baris
├── dashboard/                # [Theo] Konfigurasi/ekspor Metabase atau Superset
├── docs/
│   ├── kontrak-skema.md      # Kontrak skema 10 atribut, tabel Iceberg, KPI & rekonsiliasi
│   └── pembagian-tugas.md    # Pembagian kerja Troy, Nada, Theo & alur Git
└── logs/                     # Bukti pengujian (log konsumen, Spark, screenshot)
```

## Tim & Pembagian Tanggung Jawab
- **Troy (Project Leader):** Inisiasi proyek, Docker Compose, skema & data uji awal, Kafka, generator beban, tata kelola & integrasi repositori.
- **Nada (Data Engineering):** Spark Structured Streaming, Iceberg & MinIO (4 tabel), validasi/deduplikasi, late data & time travel, uji recovery Spark.
- **Theo (Analytics Engineering):** ClickHouse (`ReplacingMergeTree`), 5 kueri analitik, dashboard (5 KPI, 5 grafik, 2 filter, 1 alert), uji volume 1 juta baris, 5 temuan & 3 rekomendasi.

Detail lengkap tersedia di [docs/pembagian-tugas.md](docs/pembagian-tugas.md).

## Prasyarat
- Docker & Docker Compose (gunakan berkas `compose.yaml` atau `docker-compose.yml` dari praktikum)
- Python 3.10+
- Git

## Urutan Menjalankan Sistem (Tahap Awal)
1. Salin konfigurasi contoh dan sesuaikan nilainya di lokal (jangan commit `.env`):
   ```bash
   cp .env.example .env
   ```
2. Salin `compose.yaml` / `docker-compose.yml` dari praktikum ke folder `config/` (atau root proyek).
3. Periksa layanan yang terdaftar dan jalankan container:
   ```bash
   docker compose -f config/compose.yaml config --services
   docker compose -f config/compose.yaml up -d
   docker compose -f config/compose.yaml ps
   ```
4. Jika ada layanan berhenti, periksa log:
   ```bash
   docker compose -f config/compose.yaml logs <nama_layanan>
   ```
5. Lanjutkan implementasi berurutan sesuai [docs/kontrak-skema.md](docs/kontrak-skema.md):
   - Producer 5 pesan → Kafka `kopi_uji` → verifikasi urutan `KOP-T001, KOP-T002, KOP-T001, KOP-T003, KOP-T004`
   - Spark → `kopi.bronze` (`COUNT(*) = 5`) → `silver` (`3`), `rejected` (`2`), `gold` (`3 baris / 2 menit`)
   - ClickHouse `kopi.penjualan` (`FINAL`) → `SUM(pendapatan) = 48000`
   - Dashboard auto-refresh → kirim `KOP-T005` → `SUM(pendapatan) = 66000`

## Menghentikan Layanan
```bash
docker compose -f config/compose.yaml down
```

## Contoh Masukan & Hasil yang Diharapkan (`sesi = latihan`)
| Tahap | Sebelum `KOP-T005` (5 pesan awal) | Sesudah `KOP-T005` |
|---|---:|---:|
| Baris Bronze | 5 | 6 |
| Baris Silver (Transaksi valid) | 3 | 4 |
| Baris Rejected | 2 | 2 |
| Pembayaran sukses | 2 | 3 |
| Barang terjual | 3 gelas | 4 gelas |
| Pendapatan | Rp48.000 | Rp66.000 |
| Persentase gagal | 33,33% (1/3) | 25,00% (1/4) |

## Catatan Keamanan & Privasi
- Semua kode kasir, gerai, dan transaksi bersifat fiktif.
- Jangan mengunggah berkas `.env`, token, atau kata sandi asli ke GitHub.
