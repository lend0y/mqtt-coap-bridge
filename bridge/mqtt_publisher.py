"""MQTT publisher: aplikasi sumber arah MQTT -> CoAP.

Contoh:
    python mqtt_publisher.py --run-id R1-01 --rate 10 --unit min --duration 600
    python mqtt_publisher.py --run-id S10 --rate 10 --unit s --count 200
Log: sent_mqtt2coap.csv dan runs.csv
"""

from __future__ import annotations

import argparse
import asyncio
import threading

import paho.mqtt.client as mqtt

from common import Config, encode, hostname, log
from loadgen import add_args, run_schedule

NAME = "mqtt-publisher"


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    add_args(parser)
    args = parser.parse_args()

    connected = threading.Event()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"publisher-{hostname()}-{args.run_id}",
                         protocol=mqtt.MQTTv311)
    client.on_connect = lambda c, u, f, rc, p: connected.set() if rc == 0 else None
    client.max_inflight_messages_set(100)
    client.max_queued_messages_set(0)
    client.connect_async(Config.MQTT_HOST, Config.MQTT_PORT, keepalive=60)
    client.loop_start()
    if not await asyncio.to_thread(connected.wait, 15):
        raise SystemExit(f"broker {Config.MQTT_HOST}:{Config.MQTT_PORT} tidak dapat dihubungi")
    log(NAME, f"terhubung ke {Config.MQTT_HOST}:{Config.MQTT_PORT}, "
              f"publish ke {Config.TOPIC_MQTT_TO_COAP}")

    async def send(msg: dict) -> tuple[bool, str]:
        info = client.publish(Config.TOPIC_MQTT_TO_COAP, encode(msg), qos=Config.MQTT_QOS)
        await asyncio.to_thread(info.wait_for_publish, 30)
        return info.is_published(), "" if info.is_published() else f"rc={info.rc}"

    await run_schedule(args, "mqtt2coap", NAME, send)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
