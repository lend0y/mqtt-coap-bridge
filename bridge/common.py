"""Utilitas bersama: konfigurasi dari environment, format pesan, validasi, dan log CSV.

Semua komponen memakai format pesan JSON yang sama:

    {
      "id": "R1-03-000042",      # ID unik pesan (run_id + nomor urut)
      "run_id": "R1-03",         # skenario + nomor pengulangan
      "seq": 42,                 # nomor urut di dalam run
      "sent_ts": 1765170000.123, # waktu kirim oleh aplikasi sumber (epoch detik)
      "source": "mqtt-publisher",
      "via": [],                 # jejak komponen yang sudah meneruskan pesan
      "size": 1024,              # panjang payload (byte)
      "sha256": "...",           # hash payload untuk cek integritas
      "payload": "..."           # data uji
    }
"""

from __future__ import annotations

import base64
import csv
import hashlib
import json
import os
import socket
import threading
import time
from pathlib import Path

# aiocoap secara bawaan memakai transport udp6 yang membutuhkan IPv6. Banyak jaringan
# container dan VM hanya IPv4, jadi dipakai transport berbasis socket biasa yang juga
# berjalan di IPv4. Nilai ini tetap bisa diganti lewat environment variable.
os.environ.setdefault("AIOCOAP_CLIENT_TRANSPORT", "simple6")
os.environ.setdefault("AIOCOAP_SERVER_TRANSPORT", "simplesocketserver")

REQUIRED_FIELDS = {
    "id": str,
    "run_id": str,
    "seq": int,
    "sent_ts": (int, float),
    "source": str,
    "payload": str,
    "sha256": str,
}

BRIDGE_TAG = "conversion-server"


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


def env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def env_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


class Config:
    """Alamat, port, topik, dan resource. Semua bisa diganti lewat environment variable."""

    MQTT_HOST = env("MQTT_HOST", "127.0.0.1")
    MQTT_PORT = env_int("MQTT_PORT", 1883)
    MQTT_QOS = env_int("MQTT_QOS", 1)
    # Arah 1: publisher -> broker -> conversion server -> CoAP /mqtt/data
    TOPIC_MQTT_TO_COAP = env("TOPIC_MQTT_TO_COAP", "iot/mqtt2coap")
    # Arah 2: CoAP /coap/data -> conversion server -> broker -> subscriber
    TOPIC_COAP_TO_MQTT = env("TOPIC_COAP_TO_MQTT", "iot/coap2mqtt")

    COAP_HOST = env("COAP_HOST", "127.0.0.1")
    COAP_PORT = env_int("COAP_PORT", 5683)
    # alamat yang di-bind CoAP server; transport simplesocketserver tidak bisa
    # bind ke 0.0.0.0, jadi di Docker diisi IP statis container (lihat compose)
    COAP_BIND = env("COAP_BIND", "127.0.0.1")
    RES_MQTT_TO_COAP = env("RES_MQTT_TO_COAP", "mqtt/data")
    RES_COAP_TO_MQTT = env("RES_COAP_TO_MQTT", "coap/data")

    POLL_INTERVAL = env_float("POLL_INTERVAL", 1.0)
    LOG_DIR = Path(env("LOG_DIR", "data/raw"))

    @classmethod
    def coap_uri(cls, resource: str) -> str:
        host = cls.COAP_HOST
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        return f"coap://{host}:{cls.COAP_PORT}/{resource}"


def now() -> float:
    """Waktu dinding dalam detik epoch. Semua proses pada satu host berbagi jam yang sama."""
    return time.time()


def make_payload(size: int, seed: str) -> str:
    """Payload uji berukuran `size` karakter ASCII.

    Jika scapy terpasang dan USE_SCAPY=1, byte acak dibuat dengan generator scapy
    (RandBin), sesuai saran tugas. Tanpa scapy dipakai os.urandom. Hasilnya di-encode
    base64 supaya aman di dalam JSON, lalu dipotong tepat `size` karakter.
    """
    raw_len = (size * 3) // 4 + 4
    raw = None
    if os.getenv("USE_SCAPY", "0") == "1":
        try:
            from scapy.volatile import RandBin  # type: ignore

            raw = bytes(RandBin(raw_len))
        except Exception:  # scapy tidak tersedia: jatuh ke os.urandom
            raw = None
    if raw is None:
        raw = os.urandom(raw_len)
    text = base64.b64encode(raw).decode("ascii")
    while len(text) < size:
        text += text
    return text[:size]


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build_message(run_id: str, seq: int, source: str, payload: str) -> dict:
    return {
        "id": f"{run_id}-{seq:06d}",
        "run_id": run_id,
        "seq": seq,
        "sent_ts": now(),
        "source": source,
        "via": [],
        "size": len(payload),
        "sha256": sha256_text(payload),
        "payload": payload,
    }


def encode(msg: dict) -> bytes:
    return json.dumps(msg, separators=(",", ":")).encode("utf-8")


def decode_and_validate(raw: bytes) -> tuple[dict | None, str]:
    """Kembalikan (pesan, "ok") atau (None, alasan) bila pesan tidak valid."""
    try:
        msg = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"bukan JSON: {exc.__class__.__name__}"
    if not isinstance(msg, dict):
        return None, "bukan objek JSON"
    for field, kind in REQUIRED_FIELDS.items():
        if field not in msg:
            return None, f"field {field} tidak ada"
        if not isinstance(msg[field], kind) or isinstance(msg[field], bool):
            return None, f"tipe field {field} salah"
    if sha256_text(msg["payload"]) != msg["sha256"]:
        return None, "hash payload tidak cocok"
    if not isinstance(msg.get("via", []), list):
        return None, "field via harus list"
    return msg, "ok"


class CsvLog:
    """Logger CSV append-only yang aman dipakai dari beberapa thread."""

    def __init__(self, name: str, fields: list[str]):
        Config.LOG_DIR.mkdir(parents=True, exist_ok=True)
        self.path = Config.LOG_DIR / f"{name}.csv"
        self.fields = fields
        self._lock = threading.Lock()
        new_file = not self.path.exists() or self.path.stat().st_size == 0
        self._fh = open(self.path, "a", newline="", encoding="utf-8")
        self._writer = csv.DictWriter(self._fh, fieldnames=fields, extrasaction="ignore")
        if new_file:
            self._writer.writeheader()
            self._fh.flush()

    def write(self, **row) -> None:
        with self._lock:
            self._writer.writerow(row)
            self._fh.flush()

    def close(self) -> None:
        with self._lock:
            self._fh.close()


def log(component: str, text: str) -> None:
    """Log teks ke stdout dengan timestamp, terbaca lewat docker logs."""
    stamp = time.strftime("%H:%M:%S", time.localtime()) + f".{int((time.time() % 1) * 1000):03d}"
    print(f"{stamp} [{component}] {text}", flush=True)


def hostname() -> str:
    return socket.gethostname()
