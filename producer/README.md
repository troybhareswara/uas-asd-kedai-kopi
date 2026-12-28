# Producer (Bagian Troy)

Isi yang perlu dibuat di folder ini:
1. Producer uji 5 pesan: membaca `../data/transaksi.jsonl` baris per baris dan mengirim setiap baris sebagai 1 pesan JSON ke topik Kafka `kopi_uji` (1 partisi).
2. Producer tambahan: mengirim `../data/tambahan.jsonl` (`KOP-T005`) untuk uji pembaruan otomatis dashboard.
3. Generator beban otomatis: ID berurutan (`KOP-U000001`, dst.), timestamp real-time UTC ISO-8601, `sesi` terpisah (`beban_01`), variasi menu/jumlah (1–3)/gerai (`A`/`B`)/pembayaran (`tunai`/`QRIS`), sebagian gagal, serta pengaturan laju **10 → 50 → 100 pesan/detik** dengan pencatatan laju aktual.
