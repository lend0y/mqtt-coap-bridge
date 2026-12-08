"""Conversion server: jembatan dua arah MQTT <-> CoAP.

Modul A, MQTT -> CoAP
    Berperan sebagai MQTT subscriber pada TOPIC_MQTT_TO_COAP dan CoAP POST client
    ke /RES_MQTT_TO_COAP. Pesan dari callback paho dimasukkan ke antrean asyncio,
    lalu dikirim oleh worker sebagai CoAP POST dengan ID dan payload yang sama.

Modul B, CoAP -> MQTT
    Berperan sebagai CoAP GET client yang membaca /RES_COAP_TO_MQTT setiap
    POLL_INTERVAL detik, dan MQTT publisher ke TOPIC_COAP_TO_MQTT.

Pengaman:
    * deduplikasi: ID yang sudah diproses disimpan (per arah), sehingga pesan QoS 1
      yang terkirim ulang atau data CoAP yang belum berganti tidak diteruskan dua kali;
    * pencegahan loop: setiap pesan yang diteruskan diberi tanda BRIDGE_TAG pada field
      "via"; pesan yang sudah membawa tanda itu tidak pernah diteruskan lagi. Topik dan
      resource kedua arah juga dipisahkan;
    * validasi struktur JSON dan hash payload sebelum konversi.

Log CSV (folder LOG_DIR):
    converter_mqtt2coap.csv  satu baris per pesan arah A
    converter_coap2mqtt.csv  satu baris per hasil polling arah B
    converter_resources.csv  sampel CPU dan memori proses setiap RESOURCE_INTERVAL detik
"""

from __future__ import annotations

import asyncio
import json
import signal
import threading
from collections import OrderedDict

import aiocoap
import paho.mqtt.client as mqtt
import psutil

from common import (BRIDGE_TAG, Config, CsvLog, decode_and_validate, env_float, env_int,
                    hostname, log, now)

NAME = "converter"
WORKERS = env_int("CONVERTER_WORKERS", 1)
QUEUE_MAX = env_int("CONVERTER_QUEUE_MAX", 10000)
RESOURCE_INTERVAL = env_float("RESOURCE_INTERVAL", 1.0)
COAP_TIMEOUT = env_float("COAP_TIMEOUT", 30.0)

A_LOG = CsvLog("converter_mqtt2coap", [
    "id", "run_id", "seq", "sent_ts", "recv_ts", "conv_start_ts", "conv_end_ts",
    "conv_delay", "queue_wait", "coap_code", "status", "note",
])
B_LOG = CsvLog("converter_coap2mqtt", [
    "poll_ts", "get_rtt", "coap_code", "id", "run_id", "seq", "sent_ts",
    "recv_ts", "publish_ts", "conv_delay", "decision", "note",
])
R_LOG = CsvLog("converter_resources", ["ts", "cpu_percent", "rss_mb", "threads", "queue_len"])


class SeenIds:
    """Himpunan ID terbatas (LRU) agar memori tidak tumbuh tanpa batas."""

    def __init__(self, limit: int = 200_000):
        self.limit = limit
        self._ids: OrderedDict[str, None] = OrderedDict()
        self._lock = threading.Lock()

    def add_if_new(self, key: str) -> bool:
        with self._lock:
            if key in self._ids:
                return False
            self._ids[key] = None
            if len(self._ids) > self.limit:
                self._ids.popitem(last=False)
            return True


class Converter:
    def __init__(self) -> None:
        self.loop: asyncio.AbstractEventLoop | None = None
        self.queue: asyncio.Queue | None = None
        self.coap: aiocoap.Context | None = None
        self.seen_a = SeenIds()
        self.seen_b = SeenIds()
        self.last_b_id: str | None = None
        self.mqtt_connected = threading.Event()
        self.stop = asyncio.Event()
        self.mqtt = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"converter-{hostname()}",
            protocol=mqtt.MQTTv311,
        )
        self.mqtt.on_connect = self.on_connect
        self.mqtt.on_disconnect = self.on_disconnect
        self.mqtt.on_message = self.on_mqtt_message
        self.mqtt.reconnect_delay_set(min_delay=1, max_delay=5)

    # ------------------------------------------------------------------ MQTT
    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            log(NAME, f"koneksi MQTT ditolak: {reason_code}")
            return
        client.subscribe(Config.TOPIC_MQTT_TO_COAP, qos=Config.MQTT_QOS)
        self.mqtt_connected.set()
        log(NAME, f"terhubung ke broker {Config.MQTT_HOST}:{Config.MQTT_PORT}, "
                  f"subscribe {Config.TOPIC_MQTT_TO_COAP} (QoS {Config.MQTT_QOS})")

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.mqtt_connected.clear()
        log(NAME, f"koneksi MQTT terputus ({reason_code}), paho akan mencoba ulang")

    def on_mqtt_message(self, client, userdata, message):
        """Dipanggil di thread paho. Catat recv_ts lalu serahkan ke loop asyncio."""
        recv_ts = now()
        assert self.loop is not None
        self.loop.call_soon_threadsafe(self._enqueue, message.payload, recv_ts)

    def _enqueue(self, raw: bytes, recv_ts: float) -> None:
        assert self.queue is not None
        try:
            self.queue.put_nowait((raw, recv_ts))
        except asyncio.QueueFull:
            A_LOG.write(recv_ts=recv_ts, status="dropped", note="antrean penuh")

    # ------------------------------------------------ Modul A: MQTT -> CoAP
    async def worker_a(self, index: int) -> None:
        assert self.queue is not None and self.coap is not None
        uri = Config.coap_uri(Config.RES_MQTT_TO_COAP)
        while True:
            raw, recv_ts = await self.queue.get()
            try:
                await self._forward_to_coap(raw, recv_ts, uri)
            except Exception as exc:  # jangan biarkan worker mati
                A_LOG.write(recv_ts=recv_ts, status="error", note=repr(exc)[:200])
                log(NAME, f"[A] error tak terduga: {exc!r}")
            finally:
                self.queue.task_done()

    async def _forward_to_coap(self, raw: bytes, recv_ts: float, uri: str) -> None:
        msg, reason = decode_and_validate(raw)
        if msg is None:
            A_LOG.write(recv_ts=recv_ts, status="invalid", note=reason)
            log(NAME, f"[A] pesan tidak valid dibuang: {reason}")
            return
        base = dict(id=msg["id"], run_id=msg["run_id"], seq=msg["seq"],
                    sent_ts=msg["sent_ts"], recv_ts=recv_ts)
        if BRIDGE_TAG in msg.get("via", []):
            A_LOG.write(**base, status="skip_loop", note="pesan sudah melewati converter")
            return
        if not self.seen_a.add_if_new(msg["id"]):
            A_LOG.write(**base, status="skip_duplicate", note="ID sudah pernah diproses")
            return

        msg["via"] = msg.get("via", []) + [BRIDGE_TAG]
        payload = json.dumps(msg, separators=(",", ":")).encode()
        conv_start = now()
        request = aiocoap.Message(code=aiocoap.POST, uri=uri, payload=payload,
                                  content_format=50)
        try:
            response = await asyncio.wait_for(self.coap.request(request).response,
                                              timeout=COAP_TIMEOUT)
            code = str(response.code)
            ok = response.code.is_successful()
            err = "" if ok else "respons CoAP gagal"
        except Exception as exc:
            code, ok, err = "-", False, repr(exc)[:200]
        conv_end = now()
        A_LOG.write(
            **base, conv_start_ts=conv_start, conv_end_ts=conv_end,
            conv_delay=conv_end - recv_ts, queue_wait=conv_start - recv_ts,
            coap_code=code, status="forwarded" if ok else "failed",
            note=err,
        )
        if msg["seq"] <= 3 or msg["seq"] % 50 == 0 or not ok:
            log(NAME, f"[A] {msg['id']} -> POST {uri} {code} "
                      f"({(conv_end - recv_ts) * 1000:.1f} ms)")

    # ------------------------------------------------ Modul B: CoAP -> MQTT
    async def poller_b(self) -> None:
        assert self.coap is not None
        uri = Config.coap_uri(Config.RES_COAP_TO_MQTT)
        log(NAME, f"[B] polling GET {uri} setiap {Config.POLL_INTERVAL} s")
        next_tick = asyncio.get_running_loop().time()
        while True:
            next_tick += Config.POLL_INTERVAL
            await self._poll_once(uri)
            delay = next_tick - asyncio.get_running_loop().time()
            if delay < 0:  # polling lebih lama dari interval: jangan menumpuk
                next_tick = asyncio.get_running_loop().time()
                delay = 0
            await asyncio.sleep(delay)

    async def _poll_once(self, uri: str) -> None:
        poll_ts = now()
        request = aiocoap.Message(code=aiocoap.GET, uri=uri)
        try:
            response = await asyncio.wait_for(self.coap.request(request).response,
                                              timeout=COAP_TIMEOUT)
        except Exception as exc:
            B_LOG.write(poll_ts=poll_ts, get_rtt=now() - poll_ts, coap_code="-",
                        decision="error", note=repr(exc)[:200])
            return
        recv_ts = now()
        code = str(response.code)
        if not response.code.is_successful():
            B_LOG.write(poll_ts=poll_ts, get_rtt=recv_ts - poll_ts, coap_code=code,
                        decision="empty", note="resource belum berisi data")
            return
        msg, reason = decode_and_validate(response.payload)
        if msg is None:
            B_LOG.write(poll_ts=poll_ts, get_rtt=recv_ts - poll_ts, coap_code=code,
                        decision="invalid", note=reason)
            return
        base = dict(poll_ts=poll_ts, get_rtt=recv_ts - poll_ts, coap_code=code,
                    id=msg["id"], run_id=msg["run_id"], seq=msg["seq"],
                    sent_ts=msg["sent_ts"], recv_ts=recv_ts)
        if msg["id"] == self.last_b_id or not self.seen_b.add_if_new(msg["id"]):
            B_LOG.write(**base, decision="skip", note="ID sama dengan yang sudah dipublish")
            return
        if BRIDGE_TAG in msg.get("via", []):
            B_LOG.write(**base, decision="skip_loop", note="pesan sudah melewati converter")
            return
        self.last_b_id = msg["id"]

        msg["via"] = msg.get("via", []) + [BRIDGE_TAG]
        payload = json.dumps(msg, separators=(",", ":"))
        if not self.mqtt_connected.is_set():
            B_LOG.write(**base, decision="failed", note="broker MQTT tidak terhubung")
            return
        info = self.mqtt.publish(Config.TOPIC_COAP_TO_MQTT, payload, qos=Config.MQTT_QOS)
        # tunggu PUBACK tanpa memblokir event loop
        await asyncio.to_thread(info.wait_for_publish, 10)
        publish_ts = now()
        ok = info.is_published()
        B_LOG.write(**base, publish_ts=publish_ts, conv_delay=publish_ts - recv_ts,
                    decision="publish" if ok else "failed",
                    note="" if ok else f"rc={info.rc}")
        if msg["seq"] <= 3 or msg["seq"] % 20 == 0 or not ok:
            log(NAME, f"[B] {msg['id']} -> publish {Config.TOPIC_COAP_TO_MQTT} "
                      f"({(publish_ts - recv_ts) * 1000:.1f} ms)")

    # ------------------------------------------------ pemantauan sumber daya
    async def monitor(self) -> None:
        proc = psutil.Process()
        proc.cpu_percent(None)  # sampel pertama selalu 0, buang
        while True:
            await asyncio.sleep(RESOURCE_INTERVAL)
            R_LOG.write(
                ts=now(), cpu_percent=proc.cpu_percent(None),
                rss_mb=round(proc.memory_info().rss / 1_048_576, 2),
                threads=proc.num_threads(),
                queue_len=self.queue.qsize() if self.queue else 0,
            )

    # ------------------------------------------------------------- jalankan
    async def run(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.queue = asyncio.Queue(maxsize=QUEUE_MAX)
        self.coap = await aiocoap.Context.create_client_context()
        for sig in (signal.SIGINT, signal.SIGTERM):
            self.loop.add_signal_handler(sig, self.stop.set)

        self.mqtt.connect_async(Config.MQTT_HOST, Config.MQTT_PORT, keepalive=60)
        self.mqtt.loop_start()
        tasks = [asyncio.create_task(self.worker_a(i)) for i in range(WORKERS)]
        tasks += [asyncio.create_task(self.poller_b()),
                  asyncio.create_task(self.monitor())]
        log(NAME, f"conversion server berjalan (worker A={WORKERS}, "
                  f"CoAP {Config.COAP_HOST}:{Config.COAP_PORT})")
        await self.stop.wait()
        for task in tasks:
            task.cancel()
        self.mqtt.loop_stop()
        self.mqtt.disconnect()
        await self.coap.shutdown()
        log(NAME, "berhenti")


if __name__ == "__main__":
    asyncio.run(Converter().run())
