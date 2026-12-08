"""Penjadwal laju kirim bersama untuk MQTT publisher dan CoAP POST client.

Pesan dijadwalkan pada waktu absolut (t0 + i / rate), bukan sleep berulang, supaya
laju tidak melambat karena waktu proses tiap pesan. Keterlambatan terhadap jadwal
dicatat (kolom lag) agar terlihat bila pengirim tidak sanggup mengejar laju.
"""

from __future__ import annotations

import argparse
import asyncio
from typing import Awaitable, Callable

from common import CsvLog, build_message, log, make_payload, now

SENT_FIELDS = ["run_id", "id", "seq", "sent_ts", "scheduled_ts", "lag", "size",
               "sha256", "status", "note"]
RUN_FIELDS = ["run_id", "direction", "rate", "rate_unit", "msgs_per_s", "planned",
              "sent_ok", "payload_size", "start_ts", "end_ts"]


def add_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--run-id", required=True, help="contoh: R1-03")
    parser.add_argument("--rate", type=float, required=True, help="jumlah pesan per unit waktu")
    parser.add_argument("--unit", choices=["s", "min"], default="min",
                        help="satuan laju: per detik (s) atau per menit (min)")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--duration", type=float, help="lama pengiriman dalam detik")
    group.add_argument("--count", type=int, help="jumlah pesan")
    parser.add_argument("--payload-size", type=int, default=1024, help="ukuran payload (byte)")


async def run_schedule(args, direction: str, source: str,
                       send: Callable[[dict], Awaitable[tuple[bool, str]]],
                       concurrent: bool = True) -> None:
    """Kirim pesan sesuai jadwal.

    concurrent=True  : setiap pesan dikirim sebagai task terpisah (dipakai MQTT, karena
                       paho sendiri mengantrekan dan mengurutkan pesan).
    concurrent=False : pesan dikirim berurutan. Dipakai CoAP, karena dua transfer
                       blockwise (payload besar) ke resource yang sama tidak boleh
                       saling bertumpuk. Bila satu POST lebih lama dari jarak antarpesan,
                       pesan berikutnya terlambat dan keterlambatannya tercatat di kolom lag.
    """
    per_s = args.rate / 60.0 if args.unit == "min" else args.rate
    planned = args.count if args.count else max(1, int(round(args.duration * per_s)))
    sent_log = CsvLog(f"sent_{direction}", SENT_FIELDS)
    runs_log = CsvLog("runs", RUN_FIELDS)
    log(source, f"run {args.run_id}: {planned} pesan, laju {args.rate}/{args.unit} "
                f"({per_s:.3f}/s), payload {args.payload_size} B")

    pending: set[asyncio.Task] = set()
    results = {"ok": 0}
    t0 = now() + 0.5

    async def fire(msg: dict, scheduled: float) -> None:
        ok, note = await send(msg)
        results["ok"] += int(ok)
        sent_log.write(run_id=msg["run_id"], id=msg["id"], seq=msg["seq"],
                       sent_ts=msg["sent_ts"], scheduled_ts=scheduled,
                       lag=msg["sent_ts"] - scheduled, size=msg["size"],
                       sha256=msg["sha256"], status="ok" if ok else "failed", note=note)

    for i in range(planned):
        scheduled = t0 + i / per_s
        wait = scheduled - now()
        if wait > 0:
            await asyncio.sleep(wait)
        payload = make_payload(args.payload_size, f"{args.run_id}-{i}")
        msg = build_message(args.run_id, i + 1, source, payload)
        if concurrent:
            task = asyncio.create_task(fire(msg, scheduled))
            pending.add(task)
            task.add_done_callback(pending.discard)
        else:
            await fire(msg, scheduled)
        if (i + 1) % max(1, int(per_s * 60)) == 0:
            log(source, f"{i + 1}/{planned} pesan terkirim")

    if pending:
        await asyncio.gather(*pending)
    runs_log.write(run_id=args.run_id, direction=direction, rate=args.rate,
                   rate_unit=args.unit, msgs_per_s=round(per_s, 6), planned=planned,
                   sent_ok=results["ok"], payload_size=args.payload_size,
                   start_ts=t0, end_ts=now())
    log(source, f"run {args.run_id} selesai: {results['ok']}/{planned} pesan berhasil dikirim")
