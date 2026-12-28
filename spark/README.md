# Spark Structured Streaming & Iceberg (Bagian Nada)

Isi yang perlu dibuat di folder ini:
1. Job streaming Kafka → Iceberg `kopi.bronze` (simpan `value` mentah, partisi, offset, waktu masuk).
2. Validasi, deduplikasi per `(id_transaksi, sesi)`, join `data/menu.csv`, tulis ke `kopi.silver` dan `kopi.rejected` (beserta alasan).
3. Agregasi event time per menit ke `kopi.gold` (`sesi`, `menit`, `gerai`, `kode_menu`, `pembayaran`).
4. Uji late data (sesi terpisah, watermark 2 menit) + bukti time travel 2 snapshot ID Iceberg di MinIO.
5. Uji pemulihan (recovery): stop proses Spark → biarkan Kafka jalan → restart dengan checkpoint semula → cocokkan ID unik di `silver`.
