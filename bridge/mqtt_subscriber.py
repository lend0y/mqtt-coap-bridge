"""MQTT subscriber: aplikasi tujuan arah CoAP -> MQTT.

Berlangganan TOPIC_COAP_TO_MQTT, mencatat waktu terima, lalu memvalidasi ID dan
payload (hash SHA-256 harus sama dengan yang dibuat CoAP POST client).
Log: mqtt_subscriber.csv
"""

from __future__ import annotations

import signal
import threading

import paho.mqtt.client as mqtt

from common import Config, CsvLog, decode_and_validate, hostname, log, now

NAME = "mqtt-subscriber"
LOG = CsvLog("mqtt_subscriber", [
    "recv_ts", "topic", "qos", "dup", "id", "run_id", "seq", "sent_ts",
    "e2e_delay", "size", "via", "valid", "note",
])
seen: set[str] = set()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code != 0:
        log(NAME, f"koneksi ditolak: {reason_code}")
        return
    client.subscribe(Config.TOPIC_COAP_TO_MQTT, qos=Config.MQTT_QOS)
    log(NAME, f"terhubung ke {Config.MQTT_HOST}:{Config.MQTT_PORT}, "
              f"subscribe {Config.TOPIC_COAP_TO_MQTT}")


def on_message(client, userdata, message):
    recv_ts = now()
    msg, reason = decode_and_validate(message.payload)
    if msg is None:
        LOG.write(recv_ts=recv_ts, topic=message.topic, qos=message.qos,
                  dup=int(message.dup), valid=0, note=reason)
        log(NAME, f"pesan tidak valid: {reason}")
        return
    duplicate = msg["id"] in seen
    seen.add(msg["id"])
    LOG.write(
        recv_ts=recv_ts, topic=message.topic, qos=message.qos, dup=int(message.dup),
        id=msg["id"], run_id=msg["run_id"], seq=msg["seq"], sent_ts=msg["sent_ts"],
        e2e_delay=recv_ts - msg["sent_ts"], size=len(msg["payload"]),
        via="|".join(msg.get("via", [])), valid=1,
        note="duplikat" if duplicate else "",
    )
    if msg["seq"] <= 3 or msg["seq"] % 20 == 0:
        log(NAME, f"terima {msg['id']} e2e={(recv_ts - msg['sent_ts']) * 1000:.1f} ms "
                  f"hash=OK via={'>'.join(msg.get('via', []))}")


def main() -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"subscriber-{hostname()}", protocol=mqtt.MQTTv311)
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=5)
    client.connect_async(Config.MQTT_HOST, Config.MQTT_PORT, keepalive=60)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    client.loop_start()
    stop.wait()
    client.loop_stop()
    client.disconnect()
    log(NAME, "berhenti")


if __name__ == "__main__":
    main()
