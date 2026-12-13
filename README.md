# Disaster Data Aggregator — ETL Pipeline with RabbitMQ

**Proyek UAS Komputasi Berbasis Jaringan** — Sistem agregator data bencana dari beberapa sumber publik, dibangun dengan arsitektur ETL (Extract–Transform–Load) berbasis *message queue* RabbitMQ dan *worker-based job scheduling*.

## 📄 Dokumen Proyek (Proposal & Laporan)

| Dokumen | Lokasi | Keterangan |
| --- | --- | --- |
| **Proposal UAS** | [`proposal/Proposal_UAS_KBJ_Muhammad Ainurrofiq Anwar Buhang(26051905007)_Meakhel Gunawan(26051905019)_Alina Rusyda Hariadi(26051905023).pdf`](proposal/Proposal_UAS_KBJ_Muhammad%20Ainurrofiq%20Anwar%20Buhang%2826051905007%29_Meakhel%20Gunawan%2826051905019%29_Alina%20Rusyda%20Hariadi%2826051905023%29.pdf) | Proposal awal proyek |
| **Laporan Kemajuan / Akhir** | [`laporan/Laporan_UAS_KBJ_Muhammad Ainurrofiq Anwar Buhang(26051905007)_Meakhel Gunawan(26051905019)_Alina Rusyda Hariadi(26051905023).pdf`](laporan/Laporan_UAS_KBJ_Muhammad%20Ainurrofiq%20Anwar%20Buhang%2826051905007%29_Meakhel%20Gunawan%2826051905019%29_Alina%20Rusyda%20Hariadi%2826051905023%29.pdf) | Format laporan kemajuan dan laporan akhir disamakan (sesuai arahan dosen) |
| **Formulir Pernyataan Penggunaan Generative AI** | [`laporan/Formulir Pernyataan Penggunaan Generative AI.pdf`](laporan/Formulir%20Pernyataan%20Penggunaan%20Generative%20AI.pdf) | Pernyataan penggunaan AI, dilampirkan bersama laporan |

> Mata kuliah **Komputasi Berbasis Jaringan** — Tim: Muhammad Ainurrofiq Anwar Buhang (26051905007), Meakhel Gunawan (26051905019), Alina Rusyda Hariadi (26051905023).

---

## 1. Latar Belakang

Data bencana (gempa, banjir, erupsi, dll.) tersebar di banyak penyedia data publik dengan format yang berbeda-beda. Sistem ini mensinkronkan data dari:

| Sumber                 | Format | Jenis data                                   |
| ---------------------- | ------ | -------------------------------------------- |
| **USGS Earthquake**    | JSON   | Gempa bumi global (realtime feed)            |
| **BMKG Indonesia**     | XML    | Gempa dirasakan di Indonesia                 |
| **NASA EONET**          | JSON   | Natural event tracker satelit NASA (wildfire, siklon, vulkan, gempa, dll.) |
| **EM-DAT style CSV**   | CSV    | Dump historis 1–2 tahun (33 kejadian, 2024–2025) |

Keempat sumber memiliki skema berbeda. Sistem akan melakukan **standarisasi format** ke satu skema `disasters`, **entity matching** (menghitung `group_key = event_type|tanggal|lat|lon` sehingga event yang sama dari sumber berbeda otomatis mengelompok), **klasifikasi severity** (`low|moderate|high|severe` berdasarkan tipe event & magnitude), dan **NLP sederhana** (ekstraksi top-K keyword dari narasi — zero-dependency, lihat `src/transformers/nlp.py`).

## 2. Arsitektur

```
                 ┌──────────────┐
                 │   Client /   │  (CLI / Scheduler APScheduler)
                 │  Scheduler   │
                 └──────┬───────┘
                        │ publish job
                        ▼
      ╔══════════════════════════════════════════╗
      ║        RabbitMQ (topic exchange)         ║
      ║            etl.exchange                  ║
      ║                                          ║
      ║  routing key          queue    binding   ║
      ║  extract.<source>  → extract.queue       ║
      ║  transform.<src>   → transform.queue     ║
      ║  load.<entity>     → load.queue          ║
      ╚═════╤═══════════════╤═══════════════╤════╝
            │               │               │
            ▼               ▼               ▼
      ┌──────────┐   ┌───────────┐   ┌──────────┐
      │ Worker 1 │   │ Worker 3  │   │ Worker 4 │
      │ Extract  │   │ Transform │   │   Load   │
      │ Worker 2 │   │           │   │          │
      │ Extract  │   │           │   │          │
      └────┬─────┘   └─────┬─────┘   └────┬─────┘
           │ fetch         │ parse +      │ INSERT
           │ APIs/CSV      │ NLP          │
           ▼               ▼              ▼
      ┌──────────────────────────────────────────┐
      │  Raw dump (filesystem, intermediate)     │
      │  PostgreSQL (Result Backend)             │
      └──────────────────────────────────────────┘
```

Pemetaan ke gambar soal:

| Komponen soal   | Implementasi                                            |
| --------------- | ------------------------------------------------------- |
| Worker 1–2      | `workers/extract_worker.py` (fetch dari API/CSV)        |
| Worker 3        | `workers/transform_worker.py` (standarisasi + NLP)      |
| Worker 4        | `workers/load_worker.py` (insert ke PostgreSQL)         |
| Queue 1         | `extract.queue` — topic exchange, key `extract.*`       |
| Queue 2         | `transform.queue` — topic exchange, key `transform.*`   |
| Queue 3         | `load.queue` — topic binding `load.*` (publisher memakai key `load.disaster`) |
| Exchange        | `etl.exchange` (topic)                                  |
| Result Backend  | PostgreSQL (`disasters` table)                          |
| DB (SQL side)   | PostgreSQL diakses via psycopg                          |
| Client          | `client/producer.py`, `client/scheduler.py`             |

### Skema Result Backend (PostgreSQL)

| Tabel         | Fungsi                                                                                     |
| ------------- | ------------------------------------------------------------------------------------------ |
| `raw_events`  | Arsip raw payload per `(source, source_id)` — format asli disimpan di kolom `JSONB`        |
| `disasters`   | Hasil akhir pipeline (sudah standardized + NLP + severity + `group_key`). UPSERT idempoten |
| `job_log`     | Observability: `worker_name`, `stage`, `status`, `duration_ms` untuk tiap job              |

## 3. Pemetaan ke Tabel Breakdown Soal

| No. | Poin Bahasan      | Implementasi                                                                     |
| --- | ----------------- | -------------------------------------------------------------------------------- |
| 1   | Datadump/dataset  | `data/sample_disasters.csv` (span 2024–2025, EM-DAT-like)                        |
| 2   | Periodic          | `client/scheduler.py` (APScheduler, interval configurable)                       |
| 3   | Reader/parser     | `src/extractors/*.py` — JSON, XML, CSV                                           |
| 4   | Pre-processor     | `src/transformers/{standardizer,nlp,entity_matcher}.py`                          |
| 5   | Feeder            | `src/loaders/postgres_loader.py` → table `disasters`, `raw_events`              |
| 6   | Moda message queue| **topic exchange** + **binding** + **routing key** (lihat `src/mq.py`)           |

## 4. Multimodality

- **JSON** — USGS, NASA EONET (REST)
- **XML** — BMKG feed
- **CSV** — historical dump
- Setiap extractor meng-emit payload yang sama (dict Python) sehingga transformer agnostik terhadap format input.

## 5. Cara Menjalankan

Ada **dua jalur** — pilih salah satu sesuai ketersediaan Docker di mesin kamu:

- **Jalur A (ONLINE, Docker)** — pipeline betulan: RabbitMQ + Postgres + 4 worker + client. Ini yang paling mirip arsitektur di gambar soal.
- **Jalur B (OFFLINE, Python saja)** — simulasi pipeline dalam satu proses, pakai SQLite in-memory sebagai pengganti Postgres. Cocok kalau Docker belum bisa dipasang (butuh admin), atau untuk demo cepat & screenshot laporan.

---

### Jalur A — ONLINE (Docker, end-to-end)

#### A.1. Prasyarat

| Yang perlu dipasang | Catatan                                                               |
| ------------------- | --------------------------------------------------------------------- |
| **Docker Desktop**  | Windows/macOS — download dari https://www.docker.com/products/docker-desktop |
| **WSL 2** (Windows) | Buka PowerShell **sebagai Administrator**, jalankan `wsl --install`, lalu restart Windows. Baru kemudian install Docker Desktop. |
| **Git** (opsional)  | Untuk clone repo                                                      |

Verifikasi:
```bash
docker --version          # harus print versi
docker compose version    # harus print versi
```

#### A.2. Setup project

```bash
cd /path/ke/uas
cp .env.example .env            # Windows Git Bash: `cp` juga jalan
```

File `.env` default sudah siap pakai (user Postgres `etl/etlpass`, RabbitMQ `guest/guest`). Ubah kalau perlu.

#### A.3. Start stack (database, broker, worker)

```bash
docker compose up --build
```

Yang terjadi saat perintah ini jalan **pertama kali**:

1. Download image `rabbitmq:3.13-management` dan `postgres:16` (~800 MB, sekitar 5–10 menit).
2. Build image Python berbasis `python:3.11-slim` + install dependency dari [requirements.txt](requirements.txt).
3. Postgres start → **auto-jalankan [sql/schema.sql](sql/schema.sql)** (file di-mount ke `docker-entrypoint-initdb.d/`). Tabel `raw_events`, `disasters`, `job_log` langsung ada.
4. RabbitMQ start → tunggu healthcheck sehat (~15 detik).
5. 4 worker Python start (`extract_worker_1`, `extract_worker_2`, `transform_worker`, `load_worker`) → masing-masing declare exchange + queue + binding, lalu idle menunggu pesan.

Biarkan terminal ini terbuka — semua log worker jalan di sini. Kalau butuh terminal lain, buka tab baru.

#### A.3b. Setup database (otomatis — tapi bagus untuk diverifikasi)

**Kamu TIDAK perlu jalankan DDL manual.** Service `postgres` di [docker-compose.yml](docker-compose.yml) mem-mount [sql/schema.sql](sql/schema.sql) ke folder spesial `/docker-entrypoint-initdb.d/`. Image `postgres:16` otomatis menjalankan semua `.sql` di folder itu saat container pertama kali start (saat `pgdata` volume kosong).

Verifikasi database & tabel sudah terbentuk:

```bash
# cek daftar database
docker compose exec postgres psql -U etl -l

# cek daftar tabel di database `etl`
docker compose exec postgres psql -U etl -d etl -c "\dt"

# cek struktur tabel disasters
docker compose exec postgres psql -U etl -d etl -c "\d disasters"
```

Hasil yang diharapkan: ada 3 tabel — `raw_events`, `disasters`, `job_log` — dengan index pada `event_type`, `country`, `occurred_at`, `group_key`.

**Kalau schema berubah** (mis. kamu edit [sql/schema.sql](sql/schema.sql)):

```bash
# cara 1: nuke volume → schema akan di-apply ulang saat start berikutnya
docker compose down -v
docker compose up --build

# cara 2: apply DDL tambahan tanpa menghapus data
docker compose exec -T postgres psql -U etl -d etl < sql/schema.sql
```

**Konek dari host (opsional)** — kalau mau pakai DBeaver / pgAdmin / VSCode SQLTools:

| Field    | Value       |
| -------- | ----------- |
| Host     | `localhost` |
| Port     | `5433`      |
| Database | `etl`       |
| User     | `etl`       |
| Password | `etlpass`   |

(Port host `5433` dipetakan ke port container `5432` di [docker-compose.yml](docker-compose.yml). `POSTGRES_PORT=5432` tetap digunakan antar-container.)

#### A.4. Trigger pipeline (kirim job)

Di terminal baru:

```bash
# sekali jalan, semua 4 sumber
docker compose run --rm client python client/producer.py --source all

# atau subset
docker compose run --rm client python client/producer.py --source usgs,bmkg
```

Di terminal yang menjalankan `docker compose up` akan muncul log berurutan:
```
etl_extract_1  | ... extract start source=usgs key=extract.usgs
etl_extract_1  | ... USGS returned 42 features
etl_extract_1  | ... extract done source=usgs count=42 duration=3200ms
etl_transform  | ... transform ok source=usgs id=us7000xxxx key=earthquake|2025-11-27|...
etl_load       | ... load ok source=usgs id=us7000xxxx title='M 4.5 ...'
```

#### A.5. Periodic (opsional)

Untuk mode periodik (default tiap 300 detik, bisa diubah lewat `.env`):

```bash
docker compose run --rm client python client/scheduler.py
```

Ctrl+C untuk berhenti.

#### A.6. Lihat hasil

**Via psql:**
```bash
# hitung per sumber
docker compose exec postgres psql -U etl -d etl -c \
  "SELECT source, COUNT(*) FROM disasters GROUP BY 1;"

# top-10 gempa by magnitude
docker compose exec postgres psql -U etl -d etl -c \
  "SELECT source, magnitude, country, title
     FROM disasters WHERE event_type='earthquake'
     ORDER BY magnitude DESC NULLS LAST LIMIT 10;"

# cek job_log — status tiap job per worker
docker compose exec postgres psql -U etl -d etl -c \
  "SELECT worker_name, stage, source, status, duration_ms, created_at
     FROM job_log ORDER BY created_at DESC LIMIT 20;"

# entity matching — event yang dicakup >1 sumber
docker compose exec postgres psql -U etl -d etl -c \
  "SELECT group_key, COUNT(*) AS n, array_agg(source) AS srcs
     FROM disasters GROUP BY 1 HAVING COUNT(*) > 1;"
```

**Via RabbitMQ UI:** buka browser → http://localhost:15672 (login `guest` / `guest`). Kamu bisa lihat 3 queue (`extract.queue`, `transform.queue`, `load.queue`), binding ke exchange `etl.exchange`, dan rate pesan masuk/keluar — bagus untuk screenshot laporan.

#### A.7. Shutdown

```bash
# berhenti (data Postgres tetap ada di volume `pgdata`)
docker compose down

# berhenti + hapus data
docker compose down -v
```

---

### Jalur B — OFFLINE (tanpa Docker, simulasi dalam 1 proses)

Cocok kalau Docker belum bisa dipasang (butuh admin), atau untuk demo cepat tanpa menunggu build image.

#### B.1. Prasyarat

| Yang perlu dipasang | Versi                                      |
| ------------------- | ------------------------------------------ |
| **Python**          | 3.10+ (test di 3.11, 3.12)                 |
| **pip**             | ikut Python                                |

Verifikasi: `python --version` → harus ≥ 3.10.

#### B.2. (Opsional tapi disarankan) virtual env

```bash
python -m venv .venv

# Windows (Git Bash)
source .venv/Scripts/activate
# macOS / Linux
source .venv/bin/activate
```

#### B.3. Install dependency

```bash
pip install -r requirements.txt
```

Atau subset minimum untuk simulasi (tanpa pika / psycopg / jupyter):
```bash
pip install requests xmltodict tenacity python-dotenv rapidfuzz
```

#### B.4. Setup database — TIDAK PERLU

Jalur offline pakai **SQLite in-memory** yang dibuat langsung oleh [scripts/simulate_pipeline.py](scripts/simulate_pipeline.py) (lihat konstanta `SCHEMA_SQLITE` di dalam script). Tidak perlu install Postgres, tidak perlu jalankan DDL. Semua ada di satu proses Python dan akan hilang begitu script selesai.

#### B.5. Jalankan simulasi end-to-end

```bash
python scripts/simulate_pipeline.py
```

Yang terjadi:

1. Buat **SQLite in-memory** dengan skema mirror dari [sql/schema.sql](sql/schema.sql) (tabel `raw_events`, `disasters`, `job_log`).
2. Jalankan extractor untuk 4 sumber: CSV (file lokal) + USGS/BMKG/NASA EONET (HTTP live). Kalau salah satu API down → **ALERT** di console + status `error` masuk `job_log`, sumber lain tetap jalan.
3. Setiap record masuk: standardize → NLP keyword → classify severity → hitung group_key → UPSERT ke `disasters` (dan raw payload ke `raw_events`).
4. Cetak 5 query ringkasan: count per sumber, event_type × severity, top-5 earthquake, entity matching, dan job_log.

Contoh output (potongan):

```
========================================================================
[EXTRACT] source=usgs
========================================================================
 OK  fetched=18 dt=3645ms (format=json)
 OK  transformed+loaded=18

========================================================================
QUERY 1 — count by source
========================================================================
  bmkg         15
  csv          33
  usgs         18

========================================================================
QUERY 4 — entity matching (group_key muncul di >1 sumber)
========================================================================
  earthquake|2025-03-28|22.0|96.1    n=2  sources=csv,csv
```

#### B.6. Smoke test lebih minimal (opsional)

Kalau cuma mau cek CSV + transformer (tidak hit internet):

```bash
python scripts/smoke_offline.py
```
---

### Ringkasan dua jalur

|                             | Jalur A (Docker)                     | Jalur B (Offline)                   |
| --------------------------- | ------------------------------------ | ----------------------------------- |
| RabbitMQ beneran            | ✅ exchange/queue/binding real       | ❌ dilewati (1 proses)              |
| Postgres beneran            | ✅ di container, data persisten      | ❌ SQLite in-memory                  |
| 4 worker terpisah           | ✅ container berbeda                 | ❌ dijalankan serial dalam 1 script |
| Hit API live (USGS/BMKG/RW) | ✅                                   | ✅                                  |
| Butuh admin (Windows)       | Ya (untuk pasang Docker + WSL2)      | Tidak                               |
| Waktu setup pertama kali    | 10–15 menit                          | 1–2 menit                           |
| Cocok untuk                 | demo arsitektur penuh sesuai soal    | demo cepat, screenshot, development |

## 6. Struktur Direktori

```
Disaster-Data-Aggregator/
├── docker-compose.yml           # RabbitMQ + Postgres + workers + client
├── Dockerfile                   # image untuk worker & client
├── requirements.txt
├── .env.example
├── sql/schema.sql               # DDL untuk Postgres
├── data/sample_disasters.csv    # historical dump
├── src/
│   ├── config.py                # konfigurasi dari env
│   ├── mq.py                    # wrapper pika: exchange/queue/bind/publish/consume
│   ├── db.py                    # koneksi Postgres (psycopg3)
│   ├── extractors/              # JSON/XML/CSV reader
│   ├── transformers/            # standardizer, nlp, entity_matcher
│   └── loaders/                 # Postgres loader
├── workers/
│   ├── extract_worker.py
│   ├── transform_worker.py
│   └── load_worker.py
├── client/
│   ├── producer.py              # kirim job sekali
│   └── scheduler.py             # kirim job periodik
├── scripts/
│   ├── smoke_offline.py         # smoke test minimal (CSV + transformer)
│   └── simulate_pipeline.py     # SIMULASI end-to-end tanpa Docker (SQLite in-mem)
├── notebooks/                   # dokumentasi + demo ipynb
├── proposal/                    # proposal UAS (PDF)
│   └── Proposal_UAS_KBJ_Muhammad Ainurrofiq Anwar Buhang(26051905007)_Meakhel Gunawan(26051905019)_Alina Rusyda Hariadi(26051905023).pdf
└── laporan/                     # laporan kemajuan / akhir + lampiran (PDF)
    ├── Laporan_UAS_KBJ_Muhammad Ainurrofiq Anwar Buhang(26051905007)_Meakhel Gunawan(26051905019)_Alina Rusyda Hariadi(26051905023).pdf
    └── Formulir Pernyataan Penggunaan Generative AI.pdf
```

## 7. Pembagian Peran (Tim 3 Orang)

| Nama | NIM | Tanggung jawab | Modul utama |
| --- | --- | --- | --- |
| **Muhammad Ainurrofiq Anwar Buhang** | `26051905007` | **Extract** — fetcher API/CSV, scheduler, producer | `src/extractors/*`, `workers/extract_worker.py`, `client/scheduler.py` |
| **Meakhel Gunawan** | `26051905019` | **Transform** — standardisasi, NLP, entity matching | `src/transformers/*`, `workers/transform_worker.py` |
| **Alina Rusyda Hariadi** | `26051905023` | **Load & Infra** — skema Postgres, loader, docker-compose, topologi RabbitMQ | `src/loaders/*`, `workers/load_worker.py`, `sql/`, `docker-compose.yml`, `src/mq.py` |

Kontrak antar-tahap adalah payload `dict` yang dijamin oleh extractor; setiap anggota dapat bekerja independen di modulnya masing-masing.

## 8. Pernyataan Penggunaan AI

Tim menggunakan alat bantu AI selama pengerjaan proyek ini. Pernyataan resminya tersedia pada dokumen [Formulir Pernyataan Penggunaan Generative AI.pdf](laporan/Formulir%20Pernyataan%20Penggunaan%20Generative%20AI.pdf) di folder [`laporan/`](laporan/), sebagai lampiran dari laporan akhir.

## 9. Kriteria Penilaian (self-check)

- **Real-world problem** — agregasi data bencana adalah use-case nyata (BNPB, Palang Merah, dsb).
- **Multimodality** — JSON + XML + CSV diproses dalam pipeline yang sama.
- **Clarity** — setiap tahap ETL terpisah di modul/worker berbeda; notebooks mendokumentasikan prinsip kerja.
- **Report** — lihat `notebooks/01_architecture.ipynb`, folder [`proposal/`](proposal/) untuk proposal, dan folder [`laporan/`](laporan/) untuk laporan kemajuan/akhir (PDF) beserta lampiran formulir pernyataan penggunaan Generative AI.
- **Punctuality** — stack runnable dalam satu perintah `docker compose up`.
