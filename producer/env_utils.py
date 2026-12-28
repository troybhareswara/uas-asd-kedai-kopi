"""Utilitas konfigurasi .env ringan (tanpa dependensi eksternal) dan validasi skema KOP."""

from datetime import datetime
from pathlib import Path
import os

EXPECTED_KEYS = (
    "id_transaksi",
    "kode_menu",
    "waktu",
    "jumlah",
    "status",
    "pembayaran",
    "gerai",
    "kasir",
    "jenis_pesanan",
    "sesi",
)


def load_env_file(env_path: Path | None = None) -> None:
    """Muat pasangan KEY=VALUE dari berkas .env ke os.environ bila belum diset."""
    if env_path is None:
        env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def check_event_structure(event: dict) -> list[str]:
    """Periksa apakah objek JSON punya tepat 10 atribut kontrak dan waktu ISO-8601 valid."""
    errors: list[str] = []
    if not isinstance(event, dict):
        return ["bukan objek JSON"]
    actual_keys = set(event.keys())
    expected_set = set(EXPECTED_KEYS)
    missing = sorted(expected_set - actual_keys)
    extra = sorted(actual_keys - expected_set)
    if missing:
        errors.append(f"kolom hilang: {missing}")
    if extra:
        errors.append(f"kolom berlebih: {extra}")
    waktu = event.get("waktu")
    if isinstance(waktu, str):
        try:
            datetime.fromisoformat(waktu.replace("Z", "+00:00"))
        except ValueError:
            errors.append(f"format waktu tidak valid: {waktu}")
    else:
        errors.append("waktu harus string ISO-8601")
    return errors
