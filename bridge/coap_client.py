"""CoAP POST dan GET client.

post  : aplikasi sumber arah CoAP -> MQTT. Mengirim pesan ber-ID unik ke
        /RES_COAP_TO_MQTT dengan laju tertentu.
        python coap_client.py post --run-id R2-01 --rate 10 --unit min --duration 600

get   : verifikasi arah MQTT -> CoAP. Membaca /RES_MQTT_TO_COAP secara berkala lalu
        membandingkan ID dan hash payload dengan log publisher (sent_mqtt2coap.csv).
        python coap_client.py get --interval 1 --duration 620

Log: sent_coap2mqtt.csv, runs.csv, coap_get_verify.csv
"""

from __future__ import annotations

import argparse
import asyncio
import csv

import aiocoap

from common import Config, CsvLog, decode_and_validate, encode, env_float, log, now
from loadgen import add_args, run_schedule

NAME = "coap-client"
TIMEOUT = env_float("COAP_TIMEOUT", 30.0)


async def cmd_post(args, ctx: aiocoap.Context) -> None:
    uri = Config.coap_uri(Config.RES_COAP_TO_MQTT)
    log(NAME, f"POST ke {uri}")

    async def send(msg: dict) -> tuple[bool, str]:
        request = aiocoap.Message(code=aiocoap.POST, uri=uri, payload=encode(msg),
                                  content_format=50)
        try:
            response = await asyncio.wait_for(ctx.request(request).response, TIMEOUT)
        except Exception as exc:
            return False, repr(exc)[:200]
        return response.code.is_successful(), str(response.code)

    await run_schedule(args, "coap2mqtt", NAME, send, concurrent=False)


def load_sent_hashes() -> dict[str, str]:
    path = Config.LOG_DIR / "sent_mqtt2coap.csv"
    if not path.exists():
        return {}
    with open(path, newline="", encoding="utf-8") as fh:
        return {row["id"]: row["sha256"] for row in csv.DictReader(fh)}


async def cmd_get(args, ctx: aiocoap.Context) -> None:
    uri = Config.coap_uri(Config.RES_MQTT_TO_COAP)
    verify_log = CsvLog("coap_get_verify", [
        "ts", "coap_code", "id", "run_id", "sent_ts", "age", "hash_ok",
        "id_known", "via", "result",
    ])
    log(NAME, f"GET {uri} setiap {args.interval} s selama {args.duration} s")
    last_id = None
    end = now() + args.duration
    while now() < end:
        ts = now()
        try:
            response = await asyncio.wait_for(
                ctx.request(aiocoap.Message(code=aiocoap.GET, uri=uri)).response, TIMEOUT)
        except Exception as exc:
            verify_log.write(ts=ts, coap_code="-", result=f"error {exc!r}"[:200])
            await asyncio.sleep(args.interval)
            continue
        if not response.code.is_successful():
            verify_log.write(ts=ts, coap_code=str(response.code), result="kosong")
        else:
            msg, reason = decode_and_validate(response.payload)
            if msg is None:
                verify_log.write(ts=ts, coap_code=str(response.code), result=reason)
            elif msg["id"] != last_id:
                last_id = msg["id"]
                sent = load_sent_hashes()
                known = msg["id"] in sent
                hash_ok = known and sent[msg["id"]] == msg["sha256"]
                verify_log.write(
                    ts=ts, coap_code=str(response.code), id=msg["id"],
                    run_id=msg["run_id"], sent_ts=msg["sent_ts"],
                    age=ts - msg["sent_ts"], hash_ok=int(hash_ok), id_known=int(known),
                    via="|".join(msg.get("via", [])),
                    result="cocok" if hash_ok else "tidak cocok",
                )
                log(NAME, f"GET {msg['id']}: ID {'dikenal' if known else 'TIDAK dikenal'}, "
                          f"payload {'sama' if hash_ok else 'BERBEDA'} dengan pesan MQTT awal")
        await asyncio.sleep(args.interval)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    add_args(sub.add_parser("post", help="kirim pesan ke CoAP server"))
    get = sub.add_parser("get", help="baca dan verifikasi hasil MQTT -> CoAP")
    get.add_argument("--interval", type=float, default=1.0)
    get.add_argument("--duration", type=float, default=60.0)
    args = parser.parse_args()

    ctx = await aiocoap.Context.create_client_context()
    try:
        await (cmd_post(args, ctx) if args.cmd == "post" else cmd_get(args, ctx))
    finally:
        await ctx.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
