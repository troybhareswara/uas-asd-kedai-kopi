"""Producer uji berurutan: mengirim 1 baris JSONL sebagai 1 pesan JSON ke Kafka (Langkah 5 & 15)."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from env_utils import check_event_structure, load_env_file

ROOT = Path(__file__).resolve().parent.parent


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kirim isi berkas JSONL baris per baris ke topik Apache Kafka."
    )
    parser.add_argument(
        "--input",
        default=str(ROOT / "data" / "transaksi.jsonl"),
        help="Path berkas JSONL masukan (default: data/transaksi.jsonl)",
    )
    parser.add_argument(
        "--topic",
        default=None,
        help="Nama topik Kafka (default: KAFKA_TOPIC_UJI dari .env atau 'kopi_uji')",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Alamat broker Kafka (default: KAFKA_BOOTSTRAP_SERVERS dari .env atau 'localhost:9092')",
    )
    parser.add_argument(
        "--delay-ms",
        type=int,
        default=0,
        help="Jeda antar pesan dalam milidetik (default: 0)",
    )
    parser.add_argument(
        "--log-file",
        default=None,
        help="Simpan log pengiriman ke berkas (contoh: logs/troy_producer_5_pesan.txt)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validasi dan tampilkan pesan tanpa menghubungi broker Kafka",
    )
    return parser.parse_args()


def load_messages(path: Path) -> list[dict]:
    if not path.exists():
        raise FileNotFoundError(f"Berkas masukan tidak ditemukan: {path}")
    messages: list[dict] = []
    with path.open(encoding="utf-8") as f:
        for idx, raw in enumerate(f, start=1):
            line = raw.strip()
            if not line:
                continue
            payload = json.loads(line)
            errs = check_event_structure(payload)
            if errs:
                raise ValueError(f"{path}:{idx} melanggar kontrak 10 atribut: {'; '.join(errs)}")
            messages.append(payload)
    return messages


def write_log(lines: list[str], log_path: Path | None) -> None:
    if not log_path:
        return
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[OK] Log tersimpan ke {log_path}")


def main() -> int:
    load_env_file()
    args = parse_args()

    input_path = Path(args.input)
    topic = args.topic or os.getenv("KAFKA_TOPIC_UJI", "kopi_uji")
    bootstrap = args.bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    log_path = Path(args.log_file) if args.log_file else None

    messages = load_messages(input_path)
    out_lines: list[str] = []

    if args.dry_run:
        header = f"[DRY-RUN] Validasi {len(messages)} pesan dari {input_path} -> topik '{topic}' ({bootstrap})"
        print(header)
        out_lines.append(header)
        for i, payload in enumerate(messages, start=1):
            entry = (
                f"{i}. id={payload['id_transaksi']} menu={payload['kode_menu']} "
                f"qty={payload['jumlah']} status={payload['status']} "
                f"bayar={payload['pembayaran']} gerai={payload['gerai']} sesi={payload['sesi']}"
            )
            print(entry)
            out_lines.append(entry)
        write_log(out_lines, log_path)
        return 0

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
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    try:
        for i, payload in enumerate(messages, start=1):
            future = producer.send(topic, value=payload)
            meta = future.get(timeout=10)
            entry = (
                f"{i}. id={payload['id_transaksi']} topic={meta.topic} "
                f"partition={meta.partition} offset={meta.offset}"
            )
            print(entry)
            out_lines.append(entry)
            if args.delay_ms > 0 and i < len(messages):
                time.sleep(args.delay_ms / 1000.0)
        producer.flush()
    finally:
        producer.close()

    summary = f"[OK] Total terkirim: {len(messages)} pesan ke topik '{topic}'."
    print(summary)
    out_lines.append(summary)
    write_log(out_lines, log_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
