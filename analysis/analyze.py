"""Merangkum log mentah menjadi CSV ringkasan dan grafik.

    python analysis/analyze.py --raw data/raw --out data

Keluaran
    data/summary/summary_runs.csv      satu baris per run (keberhasilan, loss, delay, CPU)
    data/summary/summary_minutes.csv   rerata per menit untuk setiap run R1/R2
    data/summary/summary_scenarios.csv rerata seluruh pengulangan per skenario
    data/summary/missing_ids.csv       daftar ID yang hilang
    data/figures/*.png                 grafik delay dan CPU per menit

Definisi metrik (bagian 4.2 tugas)
    keberhasilan konversi = N unik diterima tujuan / N terkirim x 100%
    conversion loss       = (N terkirim - N unik diterima) / N terkirim x 100%
    delay konversi        = waktu selesai konversi - waktu data diterima converter
                            (A: POST CoAP selesai - pesan MQTT diterima;
                             B: PUBACK diterima - respons GET CoAP diterima)
    delay ujung ke ujung  = waktu aplikasi tujuan menerima - waktu aplikasi sumber mengirim
                            (A: CoAP server menyimpan POST; B: MQTT subscriber menerima)
    CPU dan memori        = rerata, puncak, dan persentil ke-95 sampel psutil converter
                            selama jendela waktu run
"""

from __future__ import annotations

import argparse
import csv
import math
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def read(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def f(x) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def mean(xs):
    xs = [x for x in xs if x is not None]
    return statistics.fmean(xs) if xs else None


def p95(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = max(0, math.ceil(0.95 * len(xs)) - 1)
    return xs[k]


def rnd(x, n=6):
    return "" if x is None else round(x, n)


def analyze(raw: Path, out: Path) -> None:
    runs = {r["run_id"]: r for r in read(raw / "runs.csv")}  # run terakhir menang bila diulang
    sent = {"mqtt2coap": read(raw / "sent_mqtt2coap.csv"),
            "coap2mqtt": read(raw / "sent_coap2mqtt.csv")}
    coap_srv = [r for r in read(raw / "coap_server.csv")
                if r["method"] == "POST" and r["note"] == "stored" and "conversion-server" in r["via"]]
    sub = [r for r in read(raw / "mqtt_subscriber.csv") if r["valid"] == "1"]
    conv_a = [r for r in read(raw / "converter_mqtt2coap.csv") if r["status"] == "forwarded"]
    conv_b = [r for r in read(raw / "converter_coap2mqtt.csv") if r["decision"] == "publish"]
    res = [(f(r["ts"]), f(r["cpu_percent"]), f(r["rss_mb"]))
           for r in read(raw / "converter_resources.csv")]

    def first_by_id(rows, ts_key):
        out_ = {}
        for r in rows:
            if r["id"] and r["id"] not in out_:
                out_[r["id"]] = r
        return out_

    dest_a = first_by_id(coap_srv, "ts")
    dest_b = first_by_id(sub, "recv_ts")
    conv_a_by = first_by_id(conv_a, "recv_ts")
    conv_b_by = first_by_id(conv_b, "recv_ts")

    summary_dir, fig_dir = out / "summary", out / "figures"
    summary_dir.mkdir(parents=True, exist_ok=True)
    fig_dir.mkdir(parents=True, exist_ok=True)

    run_rows, minute_rows, missing_rows = [], [], []
    for run_id, info in sorted(runs.items()):
        direction = info["direction"]
        start, end = f(info["start_ts"]), f(info["end_ts"])
        msgs = [r for r in sent[direction] if r["run_id"] == run_id and r["status"] == "ok"]
        if direction == "mqtt2coap":
            dest, conv = dest_a, conv_a_by
            e2e_of = lambda m, d: f(d["ts"]) - f(m["sent_ts"])  # noqa: E731
        else:
            dest, conv = dest_b, conv_b_by
            e2e_of = lambda m, d: f(d["recv_ts"]) - f(m["sent_ts"])  # noqa: E731

        n_sent = len(msgs)
        got, e2e, cdel = [], [], []
        per_min = defaultdict(lambda: {"sent": 0, "recv": 0, "e2e": [], "conv": [], "cpu": []})
        for m in msgs:
            minute = int((f(m["sent_ts"]) - start) // 60) + 1
            bucket = per_min[minute]
            bucket["sent"] += 1
            d = dest.get(m["id"])
            if d is None:
                missing_rows.append({"run_id": run_id, "direction": direction, "id": m["id"],
                                     "seq": m["seq"], "sent_ts": m["sent_ts"]})
                continue
            got.append(m["id"])
            bucket["recv"] += 1
            e = e2e_of(m, d)
            e2e.append(e)
            bucket["e2e"].append(e)
            c = conv.get(m["id"])
            if c is not None:
                cdel.append(f(c["conv_delay"]))
                bucket["conv"].append(f(c["conv_delay"]))

        cpu = [c for t, c, _ in res if t is not None and start <= t <= end]
        mem = [m for t, _, m in res if t is not None and start <= t <= end]
        for t, c, _ in res:
            if t is not None and start <= t <= end:
                per_min[int((t - start) // 60) + 1]["cpu"].append(c)

        success = 100 * len(got) / n_sent if n_sent else None
        run_rows.append({
            "run_id": run_id, "scenario": run_id.split("-")[0], "direction": direction,
            "rate": info["rate"], "rate_unit": info["rate_unit"],
            "payload_size": info["payload_size"], "n_sent": n_sent, "n_received": len(got),
            "success_pct": rnd(success, 3),
            "loss_pct": rnd(100 - success if success is not None else None, 3),
            "e2e_mean_s": rnd(mean(e2e)), "e2e_p95_s": rnd(p95(e2e)),
            "e2e_max_s": rnd(max(e2e) if e2e else None),
            "conv_mean_s": rnd(mean(cdel)), "conv_p95_s": rnd(p95(cdel)),
            "conv_max_s": rnd(max(cdel) if cdel else None),
            "cpu_mean_pct": rnd(mean(cpu), 3), "cpu_max_pct": rnd(max(cpu) if cpu else None, 3),
            "cpu_p95_pct": rnd(p95(cpu), 3),
            "mem_mean_mb": rnd(mean(mem), 2), "mem_max_mb": rnd(max(mem) if mem else None, 2),
            "duration_s": rnd(end - start, 1),
        })
        for minute in sorted(per_min):
            b = per_min[minute]
            minute_rows.append({
                "run_id": run_id, "scenario": run_id.split("-")[0], "direction": direction,
                "minute": minute, "sent": b["sent"], "received": b["recv"],
                "success_pct": rnd(100 * b["recv"] / b["sent"] if b["sent"] else None, 3),
                "e2e_mean_s": rnd(mean(b["e2e"])), "conv_mean_s": rnd(mean(b["conv"])),
                "cpu_mean_pct": rnd(mean(b["cpu"]), 3),
            })

    def write(name, rows):
        if not rows:
            return
        with open(summary_dir / name, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)
        print(f"ditulis {summary_dir / name} ({len(rows)} baris)")

    write("summary_runs.csv", run_rows)
    write("summary_minutes.csv", minute_rows)
    write("missing_ids.csv", missing_rows or [{"run_id": "", "direction": "", "id": "",
                                                "seq": "", "sent_ts": ""}])

    scen_rows = []
    by_scen = defaultdict(list)
    for r in run_rows:
        key = r["scenario"] if r["scenario"] in ("R1", "R2") else f"{r['scenario']}-{r['direction']}"
        by_scen[key].append(r)
    for key, rows in sorted(by_scen.items()):
        col = lambda k: mean([f(r[k]) for r in rows])  # noqa: E731
        scen_rows.append({
            "scenario": key, "direction": rows[0]["direction"], "runs": len(rows),
            "n_sent_total": sum(int(r["n_sent"]) for r in rows),
            "n_received_total": sum(int(r["n_received"]) for r in rows),
            "success_pct_mean": rnd(col("success_pct"), 3), "loss_pct_mean": rnd(col("loss_pct"), 3),
            "e2e_mean_s": rnd(col("e2e_mean_s")), "conv_mean_s": rnd(col("conv_mean_s")),
            "cpu_mean_pct": rnd(col("cpu_mean_pct"), 3), "cpu_p95_pct": rnd(col("cpu_p95_pct"), 3),
            "cpu_max_pct": rnd(max((f(r["cpu_max_pct"]) or 0) for r in rows), 3),
            "mem_mean_mb": rnd(col("mem_mean_mb"), 2),
        })
    write("summary_scenarios.csv", scen_rows)

    # ---------------------------------------------------------------- grafik
    labels = {"e2e_mean_s": ("Rerata delay ujung ke ujung", "delay (detik)", "e2e"),
              "conv_mean_s": ("Rerata delay konversi", "delay (detik)", "conv"),
              "cpu_mean_pct": ("Rerata penggunaan CPU conversion server", "CPU (%)", "cpu")}
    arah = {"R1": "MQTT ke CoAP", "R2": "CoAP ke MQTT"}
    for scen in ("R1", "R2"):
        rows = [r for r in minute_rows if r["scenario"] == scen]
        if not rows:
            continue
        rates = {r["run_id"]: r for r in run_rows}
        for key, (title, ylabel, tag) in labels.items():
            fig, ax = plt.subplots(figsize=(8, 4.5), dpi=150)
            cmap = plt.get_cmap("viridis")
            run_ids = sorted({r["run_id"] for r in rows})
            for i, rid in enumerate(run_ids):
                pts = [(r["minute"], f(r[key])) for r in rows
                       if r["run_id"] == rid and f(r[key]) is not None and r["minute"] <= 10]
                if not pts:
                    continue
                xs, ys = zip(*pts)
                rate = rates[rid]["rate"]
                ax.plot(xs, ys, marker="o", ms=3, lw=1.4,
                        color=cmap(i / max(1, len(run_ids) - 1)),
                        label=f"{rid.split('-')[1]} ({float(rate):g}/menit)")
            ax.set_title(f"{title} per menit, {scen} ({arah[scen]})")
            ax.set_xlabel("menit ke-")
            ax.set_ylabel(ylabel)
            ax.set_xticks(range(1, 11))
            ax.grid(alpha=0.3)
            ax.legend(title="pengulangan", fontsize=7, title_fontsize=8, ncol=2,
                      loc="upper left", bbox_to_anchor=(1.01, 1))
            fig.tight_layout()
            path = fig_dir / f"{scen}_{tag}_per_minute.png"
            fig.savefig(path)
            plt.close(fig)
            print(f"ditulis {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw", default="data/raw")
    parser.add_argument("--out", default="data")
    args = parser.parse_args()
    analyze(Path(args.raw), Path(args.out))


if __name__ == "__main__":
    main()
