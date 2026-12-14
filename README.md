# Replikasi Conversion Server MQTT ⇄ CoAP

Proyek kelompok Sistem Terdistribusi: replikasi fungsi interoperabilitas dari artikel
Sumadi dkk. (TELKOMNIKA, 2021) pada jaringan IP konvensional (jaringan bridge Docker),
tanpa SDN, OpenFlow, RYU, Mininet, maupun Open vSwitch.

## Luaran tugas

| Luaran | Lokasi |
|---|---|
| Repositori kode (source code, konfigurasi, requirements, script eksperimen) | repositori ini: `bridge/`, `experiments/`, `analysis/`, `docker-compose.yml`, `requirements.txt` |
| Data hasil (CSV mentah, CSV ringkasan, grafik) | folder `data/` (`raw/`, `summary/`, `figures/`) |
| Slide presentasi | [Google Drive](https://drive.google.com/drive/folders/1YZdkNy4NKFgwbivTYZuxemxxyKLiBVnZ?usp=sharing) |
| Laporan teknis | dikumpulkan dalam format PDF melalui LMS |

## 1. Arsitektur

Semua komponen berjalan sebagai container terpisah pada jaringan bridge IPv4 `iotnet`.

| No | Peran | Container | Alamat IP | Port / protokol | Berkas |
|---|---|---|---|---|---|
| 1 | MQTT broker | `mqtt-broker` | 172.28.0.10 | 1883/TCP | Mosquitto 2.0.20 |
| 2 | CoAP server | `coap-server` | 172.28.0.20 | 5683/UDP | `bridge/coap_server.py` |
| 3 | Conversion server | `converter` | 172.28.0.30 | client MQTT dan CoAP | `bridge/converter.py` |
| 4 | MQTT publisher | `client` | 172.28.0.50 | client MQTT | `bridge/mqtt_publisher.py` |
| 5 | MQTT subscriber | `mqtt-subscriber` | 172.28.0.40 | client MQTT | `bridge/mqtt_subscriber.py` |
| 6 | CoAP POST dan GET client | `client` | 172.28.0.50 | client CoAP | `bridge/coap_client.py` |

Topik dan resource:

| Arah | Sumber | Topik/resource perantara | Tujuan |
|---|---|---|---|
| A: MQTT → CoAP | publisher → topik `iot/mqtt2coap` | converter: subscribe, lalu CoAP POST | `coap://172.28.0.20:5683/mqtt/data` |
| B: CoAP → MQTT | CoAP POST → `coap://172.28.0.20:5683/coap/data` | converter: GET tiap 1 detik, lalu publish | topik `iot/coap2mqtt` → subscriber |

### Alur A, MQTT → CoAP
1. `mqtt_publisher.py` membuat pesan JSON (`id`, `seq`, `sent_ts`, `source`, `payload`, `sha256`) dan publish ke `iot/mqtt2coap` (QoS 1).
2. Mosquitto meneruskan pesan ke converter yang sudah subscribe.
3. Converter mencatat `recv_ts`, memvalidasi JSON dan hash payload, lalu menaruhnya di antrean.
4. Worker converter mengirim CoAP POST ke `/mqtt/data` dengan ID yang sama dan mencatat `conv_start_ts` dan `conv_end_ts`.
5. CoAP server menyimpan pesan terbaru dan membalas `2.01 Created` atau `2.04 Changed`.
6. `coap_client.py get` membaca `/mqtt/data` dan membandingkan ID serta hash dengan log publisher.

### Alur B, CoAP → MQTT
1. `coap_client.py post` mengirim pesan ber-ID unik ke `/coap/data`.
2. CoAP server hanya menyimpan pesan terbaru.
3. Converter menjalankan GET setiap `POLL_INTERVAL` (1 detik).
4. ID yang sama dengan yang terakhir diproses dilewati (keputusan `skip` tercatat).
5. ID baru dipublish ke `iot/coap2mqtt` dan converter menunggu PUBACK.
6. `mqtt_subscriber.py` menerima pesan, menghitung delay ujung ke ujung, dan memvalidasi hash.

### Pengaman pada converter
* **Deduplikasi:** himpunan ID yang sudah diproses (LRU, 200.000 ID) untuk tiap arah.
* **Pencegahan loop:** pesan yang diteruskan diberi tanda `conversion-server` di field `via`, dan pesan yang sudah bertanda tidak diteruskan lagi. Topik dan resource kedua arah juga dipisah.
* **Penanganan error:** validasi JSON dan hash, timeout CoAP, reconnect otomatis MQTT, dan worker yang tidak berhenti bila satu pesan gagal. Semua kejadian tercatat di log CSV.

## 2. Menjalankan dengan Docker (Windows, Docker Desktop)

```powershell
cd mqtt-coap-bridge
docker compose build
docker compose up -d
docker compose ps
docker network inspect iotnet      # bukti alamat IP setiap container
```

Log tiap komponen:

```powershell
docker compose logs -f converter
docker logs coap-server
docker logs mqtt-subscriber
docker logs mqtt-broker
```

### Demo singkat (untuk presentasi)

```powershell
# Arah A: 10 pesan MQTT, 1 pesan/detik, lalu verifikasi dari sisi CoAP
docker compose exec client python mqtt_publisher.py --run-id DEMO-A --rate 1 --unit s --count 10
docker compose exec client python coap_client.py get --interval 1 --duration 3

# Arah B: 5 pesan CoAP, 1 pesan tiap 2 detik
docker compose exec client python coap_client.py post --run-id DEMO-B --rate 0.5 --unit s --count 5
docker logs --tail 10 mqtt-subscriber
```

### Eksperimen otomatis

```powershell
# uji coba cepat (sekitar 5 menit) sebelum eksperimen penuh
docker compose exec client python /app/experiments/run_matrix.py R1 R2 --reps 2 --duration 60

# matriks 4.1: R1 dan R2, 10 pengulangan x 10 menit (sekitar 3,5 jam)
docker compose exec client python /app/experiments/run_matrix.py R1 R2

# konfigurasi artikel: 200 pesan pada 10 dan 20 pesan/detik, kedua arah
docker compose exec client python /app/experiments/run_matrix.py S10 S20
docker compose exec client python /app/experiments/run_matrix.py S10 S20 --payload-size 204800
```

Pengulangan yang terputus dapat dilanjutkan dengan `--start-rep`, misalnya
`run_matrix.py R2 --start-rep 6`. Sebelum memulai eksperimen ulang dari awal, kosongkan
`data/raw` dengan `docker compose down`, hapus isi folder itu, lalu `docker compose up -d`.

### Analisis

```powershell
docker compose exec client python /app/analysis/analyze.py --raw /app/data/raw --out /app/data
```

Hasilnya:

| Berkas | Isi |
|---|---|
| `data/raw/*.csv` | log mentah setiap komponen |
| `data/summary/summary_runs.csv` | keberhasilan, loss, delay, CPU per run |
| `data/summary/summary_minutes.csv` | rerata per menit setiap pengulangan |
| `data/summary/summary_scenarios.csv` | rerata seluruh pengulangan per skenario |
| `data/summary/missing_ids.csv` | daftar ID yang hilang |
| `data/figures/R{1,2}_{e2e,conv,cpu}_per_minute.png` | grafik per menit |

### Unit test

Folder `tests/` ikut disalin ke image, sehingga unit test dapat dijalankan langsung di
container (jalankan `docker compose build` lebih dulu bila image dibuat sebelum perubahan ini):

```powershell
docker compose exec client python -m unittest discover -s /app/tests -v
```

Workflow `.github/workflows/tests.yml` menjalankan unit test tersebut sekaligus
mereproduksi CSV ringkasan dan grafik dari `data/raw` pada setiap push dan pull request.

### Packet capture (bukti konektivitas)

```powershell
docker compose --profile capture up -d capture
# ... jalankan demo ...
docker compose stop capture
```

Berkas `data/pcap/converter.pcap` dapat dibuka dengan Wireshark (filter `mqtt || coap`).

## 3. Definisi metrik

| Metrik | Rumus yang dipakai |
|---|---|
| Keberhasilan konversi | N ID unik di tujuan / N terkirim × 100% |
| Conversion loss | (N terkirim − N ID unik di tujuan) / N terkirim × 100% |
| Delay konversi | waktu konversi selesai − waktu data diterima converter. A: POST selesai − pesan MQTT diterima. B: PUBACK diterima − respons GET diterima |
| Delay ujung ke ujung | waktu tujuan menerima − `sent_ts` di sumber. A: CoAP server menyimpan POST. B: subscriber menerima |
| CPU dan memori | rerata, puncak, persentil ke-95 sampel `psutil` proses converter tiap 1 detik |

Dokumen tugas menulis delay konversi sebagai "waktu penerimaan dikurangi waktu setelah
konversi berakhir". Urutan itu menghasilkan nilai negatif, sehingga yang dipakai adalah
kebalikannya (selesai − terima). Seluruh container berbagi jam host, sehingga timestamp
antarkomponen dapat dibandingkan langsung.

## 4. Konfigurasi

Semua parameter dibaca dari environment variable (lihat `docker-compose.yml`):
`MQTT_HOST`, `MQTT_PORT`, `MQTT_QOS`, `COAP_HOST`, `COAP_PORT`, `COAP_BIND`,
`TOPIC_MQTT_TO_COAP`, `TOPIC_COAP_TO_MQTT`, `RES_MQTT_TO_COAP`, `RES_COAP_TO_MQTT`,
`POLL_INTERVAL`, `CONVERTER_WORKERS`, `COAP_TIMEOUT`, `RESOURCE_INTERVAL`, `LOG_DIR`,
`USE_SCAPY`.

## 5. Menjalankan tanpa Docker (pengembangan)

Butuh Python 3.11 atau lebih baru dan Mosquitto di localhost.

```bash
pip install -r requirements.txt
cd bridge
python coap_server.py & python converter.py & python mqtt_subscriber.py &
python mqtt_publisher.py --run-id T1 --rate 2 --unit s --count 10
python -m unittest discover -s ../tests
```

## 6. Catatan teknis

* aiocoap memakai transport `simple6` (client) dan `simplesocketserver` (server) supaya
  berjalan di jaringan yang hanya IPv4. Server karena itu bind ke IP container
  (`COAP_BIND`), bukan `0.0.0.0`.
* POST CoAP berpayload besar memakai blockwise transfer (RFC 7959), sehingga pengirim CoAP
  mengirim berurutan. Bila satu POST lebih lama dari jarak antarpesan, keterlambatannya
  tercatat di kolom `lag` pada `sent_coap2mqtt.csv`.
* Resource CoAP hanya menyimpan pesan terbaru, seperti pada artikel. Pada arah B, pesan
  yang datang lebih cepat dari interval polling akan tertimpa sebelum sempat dibaca.
  Secara teori, keberhasilan arah B kira-kira min(1, 60 / laju per menit) untuk polling 1 detik.

## Grafik laporan

`python analysis/report_figures.py data` membuat `data/figures/report_*.png` (R1 dan R2 berdampingan per metrik, serta keberhasilan terhadap laju) dari CSV ringkasan. Script ini membutuhkan `pandas` dan `matplotlib`, keduanya sudah tercantum di `requirements.txt`.

## Anggota kelompok

| Nama | NIM | Kontribusi |
|---|---|---|
| Ken Aryo Bimantoro | 202310370311006 | Implementasi kode, Docker Compose, eksperimen, analisis data |
| Ahmad Qayyim | 202310370311286 | Implementasi kode, Docker Compose, eksperimen, analisis data |
| Rozaq Akbar Rizqi | 202310370311040 | Laporan teknis dan slide presentasi |
| Aditya Devano Putra | 202310370311490 | Laporan teknis dan slide presentasi |

## Slide presentasi

Slide presentasi (maksimal 12 slide) tersedia di Google Drive:
https://drive.google.com/drive/folders/1YZdkNy4NKFgwbivTYZuxemxxyKLiBVnZ?usp=sharing
