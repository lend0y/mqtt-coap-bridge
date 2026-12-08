"""Menjalankan matriks pengujian secara otomatis.

Dijalankan di dalam container client (atau langsung di host saat pengembangan):

    docker compose exec client python /app/experiments/run_matrix.py R1 R2
    docker compose exec client python /app/experiments/run_matrix.py S10 S20

Skenario
    R1  MQTT -> CoAP, 10 pengulangan x 10 menit (matriks 4.1)
    R2  CoAP -> MQTT, 10 pengulangan x 10 menit (matriks 4.1)
    S10 kedua arah, 200 pesan, 10 pesan/detik (konfigurasi artikel)
    S20 kedua arah, 200 pesan, 20 pesan/detik (konfigurasi artikel)

Laju R1/R2 (--rate-mode)
    increasing (bawaan): pengulangan ke-k memakai 10*k pesan/menit, sehingga jumlah
                         paket bertambah 10 setiap pengulangan (10, 20, ..., 100/menit)
    fixed              : semua pengulangan 10 pesan/menit

Untuk uji coba cepat:  --reps 2 --duration 60
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

BRIDGE = Path(__file__).resolve().parent.parent / "bridge"
PY = sys.executable


def stamp() -> str:
    return time.strftime("%H:%M:%S")


def run(cmd: list[str]) -> int:
    print(f"{stamp()} [runner] $ {' '.join(cmd)}", flush=True)
    return subprocess.call(cmd, cwd=BRIDGE, env=os.environ.copy())


def sender_cmd(direction: str, run_id: str, rate: float, unit: str,
               duration: float | None, count: int | None, size: int) -> list[str]:
    script = ["mqtt_publisher.py"] if direction == "mqtt2coap" else ["coap_client.py", "post"]
    cmd = [PY, *script, "--run-id", run_id, "--rate", str(rate), "--unit", unit,
           "--payload-size", str(size)]
    cmd += ["--duration", str(duration)] if duration else ["--count", str(count)]
    return cmd


def run_one(direction: str, run_id: str, rate: float, unit: str, duration, count,
            size: int, drain: float) -> None:
    verifier = None
    if direction == "mqtt2coap":
        # CoAP GET client memverifikasi ID dan payload selama run berlangsung
        length = (duration or count / (rate / 60 if unit == "min" else rate)) + drain
        verifier = subprocess.Popen(
            [PY, "coap_client.py", "get", "--interval", "1", "--duration", f"{length:.0f}"],
            cwd=BRIDGE, env=os.environ.copy(), stdout=subprocess.DEVNULL)
    code = run(sender_cmd(direction, run_id, rate, unit, duration, count, size))
    if code != 0:
        print(f"{stamp()} [runner] PERINGATAN: pengirim keluar dengan kode {code}", flush=True)
    print(f"{stamp()} [runner] menunggu {drain:.0f} s agar pesan terakhir sempat tiba", flush=True)
    time.sleep(drain)
    if verifier:
        verifier.wait()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenarios", nargs="+", choices=["R1", "R2", "S10", "S20"])
    parser.add_argument("--reps", type=int, default=10, help="jumlah pengulangan R1/R2")
    parser.add_argument("--start-rep", type=int, default=1, help="lanjutkan dari pengulangan ke-n")
    parser.add_argument("--duration", type=float, default=600, help="lama tiap pengulangan (detik)")
    parser.add_argument("--base-rate", type=float, default=10, help="pesan per menit")
    parser.add_argument("--rate-mode", choices=["increasing", "fixed"], default="increasing")
    parser.add_argument("--payload-size", type=int, default=1024, help="byte")
    parser.add_argument("--count", type=int, default=200, help="jumlah pesan S10/S20")
    parser.add_argument("--drain", type=float, default=15, help="jeda setelah tiap run (detik)")
    args = parser.parse_args()

    for scen in args.scenarios:
        if scen in ("R1", "R2"):
            direction = "mqtt2coap" if scen == "R1" else "coap2mqtt"
            for rep in range(args.start_rep, args.reps + 1):
                rate = args.base_rate * (rep if args.rate_mode == "increasing" else 1)
                run_one(direction, f"{scen}-{rep:02d}", rate, "min", args.duration, None,
                        args.payload_size, args.drain)
        else:
            rate = 10 if scen == "S10" else 20
            for direction, tag in (("mqtt2coap", "M2C"), ("coap2mqtt", "C2M")):
                run_one(direction, f"{scen}-{tag}", rate, "s", None, args.count,
                        args.payload_size, args.drain)
    print(f"{stamp()} [runner] selesai. Jalankan analysis/analyze.py untuk merangkum hasil.",
          flush=True)


if __name__ == "__main__":
    main()
