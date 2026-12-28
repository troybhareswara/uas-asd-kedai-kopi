# Pembagian Tugas Tim — Proyek UAS `KOP` (Kedai Kopi)

## Anggota
1. **Troy** — Project Leader, Initiator & Ingestion/Infra Lead
2. **Nada** — Data Engineering Lead (PySpark, Iceberg, MinIO & Reliability)
3. **Theo** — Analytics Engineering Lead (ClickHouse, Dashboard, Benchmark & Business Analysis)

## Tanggung Jawab per Anggota

### Troy (Leader)
- Inisiasi repo GitHub, `.env.example`, `.gitignore`, `README.md`, dan `docs/kontrak-skema.md`.
- Setup & verifikasi Docker Compose praktikum (Langkah 1).
- `data/menu.csv`, `data/transaksi.jsonl` (5 pesan awal), `data/tambahan.jsonl` (`KOP-T005`).
- Topik Kafka `kopi_uji` (1 partisi), producer 5 pesan berurutan + log konsumen (Langkah 5).
- Generator beban Python otomatis (Langkah 17: 10 → 50 → 100 pesan/detik, `sesi = beban_01`).
- Tata kelola repositori, matriks hak akses, dan privasi data fiktif.
- Laporan: Bab I, diagram arsitektur & kamus data (Bab II), tata kelola & kontribusi (Bab V).

### Nada
- Spark Structured Streaming Kafka → `kopi.bronze` (Langkah 6, verifikasi `COUNT(*) = 5`).
- Validasi, deduplikasi `(id_transaksi, sesi)`, join `menu.csv`, tulis `kopi.silver` & `kopi.rejected` (Langkah 7–8).
- Agregasi event time per menit ke `kopi.gold` & rekonsiliasi 5 pesan (Langkah 9).
- Uji data terlambat (sesi `terlambat`), alasan partisi, bukti file MinIO & time travel 2 snapshot ID (Langkah 10).
- Uji pemulihan Spark setelah stop/restart dengan checkpoint semula (Langkah 20).
- Audit kualitas data (aturan validasi, jumlah & alasan penolakan).
- Laporan: skema 4 tabel Iceberg & partisi (Bab II), Bab III Spark/Iceberg, rekonsiliasi/time travel/streaming/recovery (Bab IV).

### Theo
- DDL ClickHouse `kopi.penjualan` (`ReplacingMergeTree(versi)`) & sinkronisasi idempotent dari `kopi.gold` (Langkah 11).
- Verifikasi SQL `FINAL` & minimal 5 kueri analitik ClickHouse (Langkah 12).
- Dashboard Metabase/Superset: 5 KPI, 5 grafik, 2 filter, 1 alert (Langkah 13–14).
- Uji pembaruan otomatis dashboard dengan `KOP-T005` + screenshot (Langkah 15).
- Uji volume ClickHouse 100K, 500K, 1M baris (3× ulang, median ms, CPU %, RAM MB, target `< 1.000 ms`) (Langkah 18).
- Minimal 5 temuan & 3 rekomendasi berbasis data penuh + diagram lineage KPI (Langkah 16, Bab V).
- Laporan: rumus KPI & lineage (Bab II), Bab III ClickHouse/dashboard, uji volume & analisis bisnis (Bab IV), kesimpulan (Bab V).

## Tugas Bersama
- **Uji beban streaming ≥ 15 menit (Langkah 19):** Troy atur laju generator (10 → 50 → 100 msg/s), Nada pantau & catat log/backlog/memori Spark, Theo pantau pembaruan ClickHouse/dashboard & hitung latensi ujung-ke-ujung.
- **Presentasi (maks. 12 slide, 15 menit):**
  - 2 menit: Masalah & arsitektur (Troy)
  - 5 menit: Demo langsung kirim 1 pesan baru (Troy kirim → Nada lacak Bronze/Silver/Gold → Theo cek ClickHouse)
  - 3 menit: Dashboard, ubah filter, 1 temuan & saran (Theo)
  - 2 menit: Uji beban & pemulihan Spark (Nada & Theo)
  - 3 menit: Tanya jawab individu (masing-masing buka & jelaskan kode sendiri)

## Konvensi Git
- Branch utama: `main` (terlindungi/siap demo).
- Branch kerja per anggota: `feat/troy-producer`, `feat/nada-spark-iceberg`, `feat/theo-clickhouse-dashboard`.
- Gunakan Pull Request singkat sebelum merge ke `main` agar tidak ada konflik skema.
