# Kontrak Skema Data — Kedai Kopi (`KOP`)

Dokumen ini menjadi acuan tunggal untuk Troy (producer/Kafka), Nada (Spark/Iceberg), dan Theo (ClickHouse/Dashboard).

## 1. Tabel Referensi Harga (`data/menu.csv`)
| Kolom | Tipe | Aturan |
|---|---|---|
| `kode_menu` | string | Primary key unik (`M01`, `M02`, ...) |
| `nama_menu` | string | Nama produk (`Kopi susu`, `Americano`) |
| `kategori` | string | Kategori produk (`Minuman`, dll.) |
| `harga_satuan` | int | Bilangan bulat dalam Rupiah (`> 0`) |
| `satuan` | string | Satuan transaksi (`gelas`) |

> Kesesuaian dengan CSV dosen:
> - `KOP-T001`: `Kopi susu`, `1 × Rp18.000 = Rp18.000`
> - `KOP-T002`: `Americano`, `2 × Rp15.000 = Rp30.000`

*(Saat pengujian beban `beban_01` atau uji volume 1 juta baris, variasi menu tambahan dapat ditambahkan ke `menu.csv` dengan persetujuan tim tanpa mengubah `M01` dan `M02`.)*

## 2. Skema Pesan Transaksi (10 Atribut JSONL)
| # | Kolom | Tipe | Contoh | Aturan Validasi |
|---:|---|---|---|---|
| 1 | `id_transaksi` | string | `KOP-T001` | Wajib, tidak kosong; unik per `sesi` |
| 2 | `kode_menu` | string | `M01` | Wajib, harus ada di `menu.csv` |
| 3 | `waktu` | timestamp ISO-8601 (UTC) | `2026-12-20T04:00:10Z` | Wajib, format tanggal+jam valid (`04:00:10Z` = `12:00:10 WITA`) |
| 4 | `jumlah` | int | `2` | Wajib, bilangan bulat positif (`> 0`) |
| 5 | `status` | string | `sukses` / `gagal` | Wajib, diseragamkan menjadi `sukses` atau `gagal` |
| 6 | `pembayaran` | string | `tunai` / `QRIS` | Metode pembayaran |
| 7 | `gerai` | string | `A` / `B` | Kode gerai |
| 8 | `kasir` | string | `K01` | Kode kasir fiktif |
| 9 | `jenis_pesanan` | string | `bungkus` / `dine_in` | Cara penyajian |
| 10 | `sesi` | string | `latihan` | Penanda isolasi skenario uji (`latihan`, `terlambat`, `beban_01`, `recovery_01`) |

## 3. Aturan Zona Waktu
- Semua pesan disimpan dalam **UTC (`Z`)** agar konsisten dengan data contoh dosen.
- Konversi tampilan & agregasi per menit menggunakan **WITA (`Asia/Makassar`, UTC+8)** sehingga `04:00:10Z` tampil sebagai `12:00:10 WITA` dan masuk bucket menit **`12:00`**.

## 4. Empat Tabel Apache Iceberg (MinIO)
1. **`kopi.bronze`** — 1 baris per pesan asli Kafka: `raw_value` (string JSON), `kafka_partition`, `kafka_offset`, `ingested_at`. Termasuk pesan duplikat dan tidak valid.
2. **`kopi.silver`** — 1 baris per transaksi valid & unik per `(id_transaksi, sesi)`: 10 atribut + `nama_menu`, `kategori`, `harga_satuan`, `pendapatan` (`jumlah × harga_satuan` jika `sukses`, `0` jika `gagal`).
3. **`kopi.rejected`** — 1 baris per pesan tersisih: `raw_value`, `kafka_partition`, `kafka_offset`, `ingested_at`, `id_transaksi` (jika terbaca), `sesi` (jika terbaca), `alasan_penolakan`.
4. **`kopi.gold`** — rekap per `(sesi, menit, gerai, kode_menu, pembayaran)` berbasis event time (`waktu`): `sukses`, `gagal`, `unit_laku`, `pendapatan`, `versi` (meningkat setiap ada perubahan).

## 5. Tabel ClickHouse (`kopi.penjualan`)
- **Engine:** `ReplacingMergeTree(versi)`
- **Urutan kunci:** `ORDER BY (sesi, menit, gerai, kode_menu, pembayaran)`
- **Aturan sinkronisasi:** setiap micro-batch mengirim **total lengkap** per kunci yang berubah dengan nilai `versi` yang lebih tinggi agar pengiriman ulang bersifat idempotent.
- **Kueri verifikasi wajib:** gunakan `FINAL` saat membaca tabel `kopi.penjualan`.

## 6. Hasil Rekonsiliasi Wajib (`sesi = latihan`)

### A. Setelah 5 Pesan Awal (`data/transaksi.jsonl`)
| Pemeriksaan | Hasil yang Diharapkan |
|---|---|
| Baris `kopi.bronze` | **5** (`KOP-T001`, `KOP-T002`, `KOP-T001`, `KOP-T003`, `KOP-T004`) |
| Baris `kopi.silver` | **3** (`KOP-T001` pertama, `KOP-T002`, `KOP-T004`) |
| Baris `kopi.rejected` | **2** (`KOP-T001` kedua = duplikat, `KOP-T003` = jumlah `-1`) |
| Baris `kopi.gold` | **3 baris** menghasilkan **2 menit** (`12:00` dan `12:01` WITA) |
| Transaksi valid | **3 transaksi** |
| Pembayaran sukses | **2 transaksi** |
| Barang terjual | **3 gelas** (`1` Kopi susu + `2` Americano) |
| Total pendapatan | **Rp48.000** (`18000 + 30000 + 0`) |
| Persentase gagal | **33,33%** (`1 / 3 × 100%`) |

Rincian `kopi.gold` awal (`sesi = latihan`, `gerai = A`):
| Menit (WITA) | Menu & Cara Bayar | Sukses | Gagal | Unit Laku | Pendapatan |
|---|---|---:|---:|---:|---:|
| `12:00` | Kopi susu (`M01`), tunai | 1 | 0 | 1 | Rp18.000 |
| `12:01` | Americano (`M02`), tunai | 1 | 0 | 2 | Rp30.000 |
| `12:01` | Kopi susu (`M01`), QRIS | 0 | 1 | 0 | Rp0 |

### B. Setelah `KOP-T005` (`data/tambahan.jsonl`)
| Indikator | Sebelum `KOP-T005` | Sesudah `KOP-T005` |
|---|---:|---:|
| Transaksi valid | 3 | **4** |
| Pembayaran sukses | 2 | **3** |
| Barang terjual | 3 gelas | **4 gelas** |
| Pendapatan | Rp48.000 | **Rp66.000** |
| Persentase gagal | 33,33% (1/3) | **25,00% (1/4)** |

## 7. Data Lineage (Contoh untuk Laporan Bab V)
Pastikan konsisten dengan skema akhir (tanpa kolom `discount` yang tidak ada di transaksi):
`Dashboard Pendapatan → ClickHouse kopi.penjualan.pendapatan (SUM) → Iceberg kopi.gold.pendapatan → Iceberg kopi.silver (jumlah × harga_satuan bila status = 'sukses', else 0) → Kafka kopi_uji (jumlah, kode_menu, status) + menu.csv (harga_satuan)`
