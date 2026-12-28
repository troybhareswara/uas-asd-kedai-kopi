"""Validasi data/menu.csv, data/transaksi.jsonl, data/tambahan.jsonl & simulasi rekonsiliasi."""

from __future__ import annotations

import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from env_utils import check_event_structure

ROOT = Path(__file__).resolve().parent.parent
WITA = timezone(timedelta(hours=8))


def load_menu(menu_path: Path) -> dict[str, int]:
    with menu_path.open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    required_cols = {"kode_menu", "nama_menu", "kategori", "harga_satuan"}
    if not rows:
        raise ValueError(f"{menu_path} kosong")
    missing = required_cols - set(rows[0].keys())
    if missing:
        raise ValueError(f"Kolom wajib hilang di {menu_path}: {sorted(missing)}")

    menu: dict[str, int] = {}
    for idx, row in enumerate(rows, start=2):
        kode = row["kode_menu"].strip()
        if not kode:
            raise ValueError(f"Baris {idx}: kode_menu kosong")
        if kode in menu:
            raise ValueError(f"Baris {idx}: duplikat kode_menu '{kode}'")
        harga = int(row["harga_satuan"])
        if harga <= 0:
            raise ValueError(f"Baris {idx}: harga_satuan harus positif ({harga})")
        menu[kode] = harga
    return menu


def load_jsonl(path: Path) -> list[dict]:
    records: list[dict] = []
    with path.open(encoding="utf-8") as f:
        for idx, raw in enumerate(f, start=1):
            line = raw.strip()
            if not line:
                continue
            obj = json.loads(line)
            errs = check_event_structure(obj)
            if errs:
                raise ValueError(f"{path}:{idx} -> {'; '.join(errs)}")
            records.append(obj)
    return records


def simulate_reconciliation(rows: list[dict], menu: dict[str, int]) -> dict:
    seen: set[tuple[str, str]] = set()
    silver: list[dict] = []
    rejected: list[tuple[str, str]] = []

    for r in rows:
        tx_id = str(r.get("id_transaksi") or "").strip()
        status = str(r.get("status") or "").strip().lower()
        kode = str(r.get("kode_menu") or "").strip()
        jumlah = r.get("jumlah")
        sesi = str(r.get("sesi") or "").strip()
        key = (tx_id, sesi)

        if not tx_id or not kode or status not in {"sukses", "gagal"}:
            rejected.append((tx_id or "<kosong>", "kolom_wajib_atau_status_tidak_valid"))
        elif not isinstance(jumlah, int) or isinstance(jumlah, bool) or jumlah <= 0:
            rejected.append((tx_id, f"jumlah_tidak_positif ({jumlah})"))
        elif kode not in menu:
            rejected.append((tx_id, f"kode_menu_tidak_dikenal ({kode})"))
        elif key in seen:
            rejected.append((tx_id, "duplikat_sudah_ada"))
        else:
            seen.add(key)
            pendapatan = jumlah * menu[kode] if status == "sukses" else 0
            menit_wita = (
                datetime.fromisoformat(r["waktu"].replace("Z", "+00:00"))
                .astimezone(WITA)
                .strftime("%H:%M")
            )
            silver.append(
                {
                    **r,
                    "status": status,
                    "pendapatan": pendapatan,
                    "menit_wita": menit_wita,
                }
            )

    sukses = [s for s in silver if s["status"] == "sukses"]
    gagal = [s for s in silver if s["status"] == "gagal"]
    gold_keys = {
        (s["sesi"], s["menit_wita"], s["gerai"], s["kode_menu"], s["pembayaran"])
        for s in silver
    }
    minutes = sorted({s["menit_wita"] for s in silver})
    fail_pct = round(len(gagal) / len(silver) * 100, 2) if silver else 0.0

    return {
        "bronze": len(rows),
        "silver": len(silver),
        "rejected": len(rejected),
        "rejected_detail": rejected,
        "sukses": len(sukses),
        "gagal": len(gagal),
        "unit_terjual": sum(s["jumlah"] for s in sukses),
        "pendapatan": sum(s["pendapatan"] for s in silver),
        "gold_rows": len(gold_keys),
        "menit_wita": minutes,
        "persen_gagal": fail_pct,
    }


def main() -> None:
    menu_path = ROOT / "data" / "menu.csv"
    sample_path = ROOT / "data" / "transaksi.jsonl"
    extra_path = ROOT / "data" / "tambahan.jsonl"

    menu = load_menu(menu_path)
    base_rows = load_jsonl(sample_path)
    extra_rows = load_jsonl(extra_path)

    print(f"[OK] {menu_path.relative_to(ROOT)}: {len(menu)} menu unik -> {menu}")
    print(f"[OK] {sample_path.relative_to(ROOT)}: {len(base_rows)} pesan (10 atribut valid)")
    print(f"[OK] {extra_path.relative_to(ROOT)}: {len(extra_rows)} pesan (10 atribut valid)")

    res_base = simulate_reconciliation(base_rows, menu)
    res_plus = simulate_reconciliation(base_rows + extra_rows, menu)

    print("\n--- Simulasi Rekonsiliasi: 5 Pesan Awal (sesi = latihan) ---")
    for k, v in res_base.items():
        print(f"  {k}: {v}")

    print("\n--- Simulasi Rekonsiliasi: Sesudah KOP-T005 ---")
    for k, v in res_plus.items():
        print(f"  {k}: {v}")

    assert res_base["bronze"] == 5 and res_base["silver"] == 3 and res_base["rejected"] == 2
    assert res_base["pendapatan"] == 48000 and res_base["unit_terjual"] == 3
    assert res_base["gold_rows"] == 3 and res_base["persen_gagal"] == 33.33
    assert res_plus["bronze"] == 6 and res_plus["silver"] == 4 and res_plus["rejected"] == 2
    assert res_plus["pendapatan"] == 66000 and res_plus["unit_terjual"] == 4
    assert res_plus["persen_gagal"] == 25.0
    print("\n[PASS] Semua angka rekonsiliasi sesuai docs/kontrak-skema.md.")


if __name__ == "__main__":
    main()
