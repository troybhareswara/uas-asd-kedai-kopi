# ClickHouse & Benchmark Volume (Bagian Theo)

Isi yang perlu dibuat di folder ini:
1. DDL tabel `kopi.penjualan` menggunakan `ReplacingMergeTree(versi)` dengan `ORDER BY (sesi, menit, gerai, kode_menu, pembayaran)`.
2. Skrip/mekanisme sinkronisasi idempotent dari `kopi.gold` (kirim total lengkap per kunci dengan `versi` yang terus naik).
3. Minimal 5 kueri analitik (termasuk kueri verifikasi `FINAL` untuk `SUM(pendapatan)`, `SUM(sukses)`, `SUM(gagal)`).
4. Skrip & hasil benchmark volume **100.000**, **500.000**, dan **1.000.000 baris** (3 pengulangan, median waktu ms, CPU %, RAM MB, target `< 1.000 ms`).
