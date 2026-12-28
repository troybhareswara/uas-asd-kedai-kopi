# Bab I — Pendahuluan (Draf Bagian Troy)

## 1.1 Latar Belakang & Masalah Pengguna
Pemilik dan pengelola **Kedai Kopi (`KOP`)** membutuhkan pemantauan transaksi secara cepat untuk mengambil keputusan operasional harian, seperti pengaturan jumlah barista pada jam ramai, perbandingan performa antar gerai, serta deteksi dini lonjakan pembayaran digital (`QRIS`) yang gagal. Jika pencatatan penjualan masih direkap manual atau secara berkala di akhir hari, pemilik baru mengetahui lonjakan permintaan atau gangguan pembayaran setelah jam sibuk berakhir.

Untuk menjawab kebutuhan tersebut, kelompok membangun sistem **analisis data transaksi real-time** berbasis arsitektur *streaming* dan *lakehouse*: transaksi yang dikirim melalui Apache Kafka diproses oleh Spark Structured Streaming ke empat tabel Apache Iceberg di MinIO (`bronze`, `silver`, `gold`, `rejected`), disajikan melalui ClickHouse (`ReplacingMergeTree`), dan divisualisasikan pada dashboard (Metabase atau Apache Superset) yang diperbarui otomatis setiap kali transaksi baru masuk.

## 1.2 Tujuan Proyek
1. Membangun pipeline pemrosesan transaksi real-time end-to-end dengan skema standar **10 atribut** dan tabel referensi harga `menu.csv`.
2. Menjamin kualitas dan ketelusuran data melalui pemisahan lapisan `bronze`, `silver`, `gold`, dan `rejected`, deduplikasi per `(id_transaksi, sesi)`, serta pencatatan riwayat snapshot *time travel* Iceberg.
3. Menyajikan **5 kueri analitik ClickHouse**, **5 indikator KPI**, **5 grafik**, **2 filter**, dan **1 peringatan (alert)** pada dashboard real-time.
4. Menguji ketahanan dan skalabilitas sistem pada volume hingga **1 juta baris**, aliran kontinu minimal **15 menit** (10 → 50 → 100 pesan/detik), serta skenario **pemulihan setelah proses Spark berhenti**.

## 1.3 Ruang Lingkup
- **Studi kasus:** Kedai Kopi (`KOP`), satuan utama `gelas` (bilangan bulat positif), dua gerai simulasi (`A` dan `B`), dua metode bayar (`tunai` dan `QRIS`), dan dua jenis pesanan (`bungkus` dan `dine_in`).
- **Data:** Seluruh data bersifat simulasi fiktif, dipisahkan per `sesi` (`latihan`, `terlambat`, `beban_01`, `recovery_01`, `volume_1m`) agar hasil pengujian tidak bercampur.
- **Lingkungan:** Berjalan di atas Docker Compose praktikum. Pembuatan aplikasi web khusus, model prediksi, dan deployment cloud di luar lingkup wajib.

## 1.4 Pertanyaan Analitik
1. Pada jam atau menit berapa pesanan kopi susu (`M01`) paling banyak terjadi?
2. Menu mana yang menyumbang **unit terjual** tertinggi dibandingkan **pendapatan** tertinggi?
3. Bagaimana perbandingan jumlah transaksi valid dan pendapatan antara **Gerai A** dan **Gerai B**?
4. Berapa **persentase pembayaran gagal** (khususnya `QRIS`) selama periode pengamatan, dan kapan sistem perlu memicu peringatan operasional?
