# Tata Kelola, Hak Akses & Perlindungan Data — Kedai Kopi (`KOP`)

Dokumen pendukung **Bab V Laporan Akhir** (disusun oleh Troy, Slide 34 & 36).

## 1. Prinsip & Data Lineage KPI Utama
Seluruh indikator di dashboard harus dapat ditelusuri sampai sumber aslinya sesuai skema aktual proyek (10 atribut transaksi tanpa kolom `discount`):

```text
Dashboard "Pendapatan"
  ← ClickHouse kopi.penjualan.pendapatan (SUM, kueri pakai FINAL)
  ← Apache Iceberg kopi.gold.pendapatan (agregasi per sesi, menit WITA, gerai, kode_menu, pembayaran)
  ← Apache Iceberg kopi.silver (jumlah × harga_satuan bila status = 'sukses', else 0)
  ← Kafka kopi_uji (jumlah, kode_menu, status) + data/menu.csv (harga_satuan)
```

## 2. Matriks Hak Akses (*Least Privilege*)
| Komponen / Peran | Kafka (`kopi_uji` / stream) | Iceberg / MinIO (`kopi.*`) | ClickHouse (`kopi.penjualan`) | Keterangan |
|---|---|---|---|---|
| **Python Generator (`producer/`)** | Write (`Produce`) | Tidak ada akses | Tidak ada akses | Hanya mengirim pesan transaksi simulasi |
| **Spark Structured Streaming (`spark/`)** | Read (`Consume`) | Read & Write (`bronze`, `silver`, `gold`, `rejected`) | Write (`Upsert` rekap Gold) | Satu-satunya penulis tabel analitik |
| **Akun Dashboard BI (Metabase / Superset)** | Tidak ada akses | Tidak ada akses | Read-only (`SELECT`) | Tidak dapat mengubah/menghapus data |
| **Pengembang / Audit Tim** | Read (konsumen uji) | Read (verifikasi snapshot & time travel) | Read (`SELECT ... FINAL`) | Modifikasi konfigurasi lewat Pull Request |

## 3. Privasi & Keamanan Repositori
- **Identitas fiktif:** seluruh kode kasir (`K01`, `K02`, `K03`), gerai (`A`, `B`), dan ID transaksi (`KOP-T001`, `KOP-U000001`) bersifat simulasi. Tidak ada nama asli, nomor telepon, email pribadi, atau nomor rekening.
- **Manajemen kredensial:** berkas `.env` berisi nilai lokal **diabaikan** oleh `.gitignore`. Repositori hanya menyimpan `.env.example` dengan nilai contoh (`change_me_*`).
- **Audit kualitas data:** setiap pesan tidak valid atau duplikat tidak dihapus diam-diam, melainkan tetap tercatat di `kopi.bronze` dan disalin ke `kopi.rejected` lengkap dengan kolom `alasan_penolakan`.

## 4. Checklist Kepatuhan Repositori Sebelum UAS
- [ ] Tidak ada berkas `.env`, token, kunci API, atau password asli di riwayat Git.
- [ ] Modul panduan internal tim (`docs/Modul-Pengerjaan-UAS-KOP.pdf`) tetap diabaikan di `.gitignore`.
- [ ] `config/compose.yaml` praktikum terpasang dan sudah diverifikasi (`docker compose ps`).
- [ ] `README.md` memuat prasyarat, urutan perintah, cara menghentikan layanan, contoh masukan, dan expected output.
- [ ] Akses repositori GitHub dan seluruh tautan lampiran dapat dibuka oleh dosen sebelum hari UAS.
