"""Generator transaksi real-time untuk uji beban (>=15 menit) dan uji pemulihan Spark."""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from env_utils import check_event_structure, load_env_file

ROOT = Path(__file__).resolve().parent.parent
RAMP_UP_STAGES = [
    (300, 10),   # Menit 0 s.d. <5  : 10 pesan/detik
    (300, 50),   # Menit 5 s.d. <10 : 50 pesan/detik
    (300, 100),  # Menit 10 s.d. 15 : 100 pesan/detik
]


def load_menu_codes(menu_path: Path) -> list[str]:
    if not menu_path.exists():
        return ["M01", "M02"]
    with menu_path.open(newline="", encoding="utf-8") as f:
        codes = [row["kode_menu"].strip() for row in csv.DictReader(f) if row.get("kode_menu")]
    return codes or ["M01", "M02"]


def make_event(seq: int, prefix: str, sesi: str, menu_codes: list[str], fail_prob: float) -> dict:
    return {
        "id_transaksi": f"{prefix}-U{seq:06d}",
        "kode_menu": random.choice(menu_codes),
        "waktu": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "jumlah": random.randint(1, 3),
        "status": "gagal" if random.random() < fail_prob else "sukses",
        "pembayaran": random.choice(["tunai", "QRIS"]),
        "gerai": random.choice(["A", "B"]),
        "kasir": random.choice(["K01", "K02", "K03"]),
        "jenis_pesanan": random.choice(["bungkus", "dine_in"]),
        "sesi": sesi,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generator transaksi Kedai Kopi (KOP) otomatis ke Kafka."
    )
    parser.add_argument("--rate", type=int, default=10, help="Laju target pesan/detik (mode tetap)")
    parser.add_argument("--duration", type=int, default=60, help="Durasi pengiriman dalam detik")
    parser.add_argument(
        "--ramp-up",
        action="store_true",
        help="Preset uji beban 15 menit (Slide 32): 0-<5m 10/s, 5-<10m 50/s, 10-15m 100/s",
    )
    parser.add_argument("--sesi", default="beban_01", help="Nilai kolom sesi (mis. beban_01, recovery_01)")
    parser.add_argument("--prefix", default="KOP", help="Prefix id_transaksi (default: KOP)")
    parser.add_argument("--start-seq", type=int, default=1, help="Nomor urut awal ID (default: 1)")
    parser.add_argument(
        "--fail-prob",
        type=float,
        default=0.12,
        help="Peluang transaksi gagal 0.0-1.0 (gunakan 0.0 untuk recovery_01 valid)",
    )
    parser.add_argument("--seed", type=int, default=None, help="Seed acak opsional untuk reproduksi")
    parser.add_argument("--topic", default=None, help="Topik Kafka tujuan")
    parser.add_argument("--bootstrap-servers", default=None, help="Alamat broker Kafka")
    parser.add_argument(
        "--rate-log",
        default=None,
        help="Berkas CSV pencatat laju kirim aktual per detik (contoh: logs/generator_rate.csv)",
    )
    parser.add_argument(
        "--id-log",
        default=None,
        help="Berkas teks pencatat semua id_transaksi yang dikirim (berguna untuk recovery_01)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simulasikan pengiriman dan validasi skema tanpa broker Kafka",
    )
    return parser.parse_args()


def main() -> int:
    load_env_file()
    args = parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    if args.rate <= 0:
        print("[ERROR] --rate harus > 0", file=sys.stderr)
        return 1
    if not (0.0 <= args.fail_prob <= 1.0):
        print("[ERROR] --fail-prob harus berada di antara 0.0 dan 1.0", file=sys.stderr)
        return 1

    topic = args.topic or os.getenv("KAFKA_TOPIC_UJI", "kopi_uji")
    bootstrap = args.bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    menu_codes = load_menu_codes(ROOT / "data" / "menu.csv")
    stages = RAMP_UP_STAGES if args.ramp_up else [(args.duration, args.rate)]

    producer = None
    if not args.dry_run:
        try:
            from kafka import KafkaProducer
        except ImportError:
            print(
                "[ERROR] Paket Python Kafka belum terpasang. Jalankan:\n"
                "  pip install -r producer/requirements.txt",
                file=sys.stderr,
            )
            return 1
        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            acks=1,
            linger_ms=5,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    rate_writer = None
    rate_fh = None
    if args.rate_log:
        rate_path = Path(args.rate_log)
        rate_path.parent.mkdir(parents=True, exist_ok=True)
        rate_fh = rate_path.open("w", newline="", encoding="utf-8")
        rate_writer = csv.writer(rate_fh)
        rate_writer.writerow(["timestamp_utc", "detik_ke", "sesi", "target_rate", "aktual_terkirim", "error"])

    id_fh = None
    if args.id_log:
        id_path = Path(args.id_log)
        id_path.parent.mkdir(parents=True, exist_ok=True)
        id_fh = id_path.open("w", encoding="utf-8")

    mode_label = "DRY-RUN" if args.dry_run else f"LIVE -> {topic} ({bootstrap})"
    print(f"[MULAI] {mode_label} | sesi={args.sesi} | menu={menu_codes} | stages={stages}")
    start_wall = time.monotonic()
    seq = args.start_seq
    total_sent = 0
    total_errors = 0
    sec_index = 0

    try:
        for stage_duration, target_rate in stages:
            for _ in range(stage_duration):
                sec_start = time.monotonic()
                sec_sent = 0
                sec_err = 0
                sec_index += 1

                for _ in range(target_rate):
                    event = make_event(seq, args.prefix, args.sesi, menu_codes, args.fail_prob)
                    seq += 1
                    errs = check_event_structure(event)
                    if errs:
                        sec_err += 1
                        continue

                    try:
                        if producer is not None:
                            producer.send(topic, value=event)
                        sec_sent += 1
                        if id_fh is not None:
                            id_fh.write(event["id_transaksi"] + "\n")
                    except Exception as exc:  # noqa: BLE001
                        sec_err += 1
                        print(f"[WARN] Gagal kirim {event['id_transaksi']}: {exc}", file=sys.stderr)

                total_sent += sec_sent
                total_errors += sec_err
                now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                print(
                    f"detik={sec_index:4d} | target={target_rate:3d}/s | "
                    f"aktual={sec_sent:3d}/s | total={total_sent} | err={sec_err}"
                )
                if rate_writer is not None:
                    rate_writer.writerow([now_utc, sec_index, args.sesi, target_rate, sec_sent, sec_err])

                elapsed_sec = time.monotonic() - sec_start
                sleep_time = 1.0 - elapsed_sec
                if sleep_time > 0:
                    time.sleep(sleep_time)

    except KeyboardInterrupt:
        print("\n[INFO] Dihentikan manual oleh pengguna (Ctrl+C).")
    finally:
        if producer is not None:
            producer.flush()
            producer.close()
        if rate_fh is not None:
            rate_fh.close()
        if id_fh is not None:
            id_fh.close()

    total_elapsed = max(time.monotonic() - start_wall, 0.001)
    avg_rate = total_sent / total_elapsed
    print(
        f"[SELESAI] total_terkirim={total_sent} | total_error={total_errors} | "
        f"durasi={total_elapsed:.2f}s | rata_rata_aktual={avg_rate:.2f} msg/s | "
        f"seq_berikutnya={seq}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
