"""CoAP server (UDP 5683) dengan dua resource.

/mqtt/data  : tujuan arah MQTT -> CoAP. Conversion server mengirim POST, CoAP GET
              client membaca data terbaru untuk verifikasi.
/coap/data  : sumber arah CoAP -> MQTT. CoAP POST client mengirim POST, conversion
              server membaca dengan GET setiap POLL_INTERVAL detik.

Setiap resource hanya menyimpan pesan TERBARU, sesuai artikel acuan. Akibatnya,
bila pesan datang lebih cepat dari interval polling, pesan lama tertimpa dan tidak
pernah terbaca oleh conversion server (inilah sumber conversion loss arah CoAP -> MQTT).
"""

from __future__ import annotations

import asyncio
import signal

import aiocoap
import aiocoap.resource as resource

from common import Config, CsvLog, decode_and_validate, log, now

NAME = "coap-server"

EVENTS = CsvLog(
    "coap_server",
    ["ts", "resource", "method", "code", "id", "run_id", "seq", "sent_ts", "size", "via", "note"],
)


class LatestDataResource(resource.Resource):
    def __init__(self, path: str):
        super().__init__()
        self.path = path
        self.latest: bytes | None = None
        self.latest_id: str | None = None

    async def render_post(self, request):
        ts = now()
        msg, reason = decode_and_validate(request.payload)
        if msg is None:
            EVENTS.write(ts=ts, resource=self.path, method="POST", code="4.00", note=reason)
            log(NAME, f"POST /{self.path} ditolak: {reason}")
            return aiocoap.Message(code=aiocoap.BAD_REQUEST, payload=reason.encode())

        code = "2.04" if self.latest is not None else "2.01"
        self.latest = request.payload
        self.latest_id = msg["id"]
        EVENTS.write(
            ts=ts, resource=self.path, method="POST", code=code, id=msg["id"],
            run_id=msg["run_id"], seq=msg["seq"], sent_ts=msg["sent_ts"],
            size=len(msg["payload"]), via="|".join(msg.get("via", [])), note="stored",
        )
        if msg["seq"] <= 3 or msg["seq"] % 50 == 0:
            log(NAME, f"POST /{self.path} {code} id={msg['id']}")
        return aiocoap.Message(
            code=aiocoap.CHANGED if code == "2.04" else aiocoap.CREATED,
            payload=msg["id"].encode(),
        )

    async def render_get(self, request):
        if self.latest is None:
            return aiocoap.Message(code=aiocoap.NOT_FOUND, payload=b"belum ada data")
        return aiocoap.Message(
            code=aiocoap.CONTENT,
            payload=self.latest,
            content_format=50,  # application/json
        )


async def main() -> None:
    root = resource.Site()
    root.add_resource([".well-known", "core"],
                      resource.WKCResource(root.get_resources_as_linkheader))
    for path in (Config.RES_MQTT_TO_COAP, Config.RES_COAP_TO_MQTT):
        root.add_resource(path.split("/"), LatestDataResource(path))

    bind = (Config.COAP_BIND, Config.COAP_PORT)
    await aiocoap.Context.create_server_context(root, bind=bind)
    log(NAME, f"CoAP server siap di udp {Config.COAP_BIND}:{Config.COAP_PORT}, resource "
              f"/{Config.RES_MQTT_TO_COAP} dan /{Config.RES_COAP_TO_MQTT}")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    log(NAME, "berhenti")


if __name__ == "__main__":
    asyncio.run(main())
