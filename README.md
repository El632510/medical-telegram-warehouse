# medical-telegram-warehouse

> **10 Academy — Week 8 Challenge**
> Shipping a Data Product: From Raw Telegram Data to an Analytical API
> Challenge period: 24 Jun – 30 Jun 2026

An end-to-end ELT data pipeline that scrapes Ethiopian medical Telegram channels, transforms the data into a star-schema warehouse with dbt, enriches it with YOLOv8 object detection, and exposes insights through a FastAPI analytical API — all orchestrated with Dagster.

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Architecture](#architecture)
3. [Prerequisites](#prerequisites)
4. [Quick Start](#quick-start)
5. [Project Structure](#project-structure)
6. [Pipeline Tasks](#pipeline-tasks)
7. [Environment Variables](#environment-variables)
8. [Running the Pipeline](#running-the-pipeline)
9. [API Endpoints](#api-endpoints)
10. [Key Dates](#key-dates)

---

## Project Overview

**Business context:** Kara Solutions needs actionable insights about Ethiopian medical businesses from public Telegram channels.

**Data sources (Task 1):**
- [CheMed123](https://t.me/CheMed123) — Medical products
- [lobelia4cosmetics](https://t.me/lobelia4cosmetics) — Cosmetics and health products
- [tikvahpharma](https://t.me/tikvahpharma) — Pharmaceuticals
- Additional channels from [et.tgstat.com/medicine](https://et.tgstat.com/medicine)

---

## Architecture

```
Telegram Channels
      │
      ▼ (Telethon)
Data Lake: data/raw/telegram_messages/YYYY-MM-DD/channel.json
           data/raw/images/{channel}/{message_id}.jpg
      │
      ▼ (load_to_postgres.py)
PostgreSQL: raw.telegram_messages
      │
      ▼ (dbt)
  staging.stg_telegram_messages
      │
      ▼ (dbt)
  marts.dim_channels
  marts.dim_dates
  marts.fct_messages
  marts.fct_image_detections   ◄── YOLOv8 (src/yolo_detect.py)
      │
      ▼ (FastAPI)
Analytical REST API  :8000/docs
      │
      ▼ (Dagster)
Scheduled & Orchestrated Pipeline  :3000
```

---

## Prerequisites

| Tool | Minimum version | Notes |
|------|----------------|-------|
| Python | 3.11 | Use a virtual environment |
| Docker Desktop | 4.x | Enable WSL 2 backend on Windows |
| Git | 2.x | |
| PostgreSQL | 16 (via Docker) | |

---

## Quick Start

### Option A — Docker (recommended)

```powershell
# 1. Clone the repo
git clone https://github.com/<your-username>/medical-telegram-warehouse.git
cd medical-telegram-warehouse

# 2. Create your secrets file
copy .env.example .env
# Open .env in Notepad and fill in your credentials

# 3. Start PostgreSQL
docker-compose up -d postgres

# 4. Verify the database is healthy
docker-compose ps
```

### Option B — Local Python virtual environment

```powershell
# From the project root
python -m venv .venv
.venv\Scripts\activate

pip install -r requirements.txt
```

---

## Project Structure

```
medical-telegram-warehouse\
├── .github\workflows\unittests.yml   # CI — runs pytest on push
├── .vscode\settings.json
├── .env.example                      # Safe template — copy to .env
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── pipeline.py                       # Dagster job definition (Task 5)
│
├── data\
│   ├── raw\
│   │   ├── telegram_messages\        # YYYY-MM-DD\channel_name.json
│   │   └── images\                   # {channel_name}\{message_id}.jpg
│   └── processed\
│
├── logs\                             # Scraper and pipeline logs
│
├── src\
│   ├── scraper.py                    # Task 1 — Telethon data extraction
│   ├── load_to_postgres.py           # Task 2 — JSON → PostgreSQL loader
│   └── yolo_detect.py               # Task 3 — YOLOv8 object detection
│
├── api\
│   ├── main.py                       # Task 4 — FastAPI application
│   ├── database.py                   # SQLAlchemy engine and session
│   └── schemas.py                    # Pydantic request/response models
│
├── medical_warehouse\                # dbt project (Task 2)
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models\
│   │   ├── staging\
│   │   │   └── stg_telegram_messages.sql
│   │   └── marts\
│   │       ├── dim_channels.sql
│   │       ├── dim_dates.sql
│   │       ├── fct_messages.sql
│   │       ├── fct_image_detections.sql
│   │       └── schema.yml
│   └── tests\
│       ├── assert_no_future_messages.sql
│       └── assert_positive_views.sql
│
├── notebooks\
├── tests\
└── scripts\
```

---

## Pipeline Tasks

| # | Task | Script | Status |
|---|------|--------|--------|
| 1 | Data Scraping & Collection | `src\scraper.py` | 🔲 TODO |
| 2 | Data Modeling & dbt Transformation | `medical_warehouse\` | 🔲 TODO |
| 3 | YOLO Object Detection Enrichment | `src\yolo_detect.py` | 🔲 TODO |
| 4 | Analytical API (FastAPI) | `api\main.py` | 🔲 TODO |
| 5 | Pipeline Orchestration (Dagster) | `pipeline.py` | 🔲 TODO |

---

## Environment Variables

Copy `.env.example` to `.env` and populate:

```env
# Telegram API (from https://my.telegram.org)
TELEGRAM_API_ID=your_api_id
TELEGRAM_API_HASH=your_api_hash
TELEGRAM_PHONE=+251XXXXXXXXX

# PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=medical_warehouse
POSTGRES_USER=warehouse_user
POSTGRES_PASSWORD=your_strong_password
```

> **Security:** `.env` is listed in `.gitignore`. Never commit it.

---

## Running the Pipeline

### Task 1 — Scrape Telegram channels

```powershell
# Local
python src\scraper.py

# Docker
docker-compose run --rm scraper
```

### Task 2 — Load and transform with dbt

```powershell
# Load raw JSON to PostgreSQL
python src\load_to_postgres.py

# Run dbt models and tests
cd medical_warehouse
dbt deps
dbt run
dbt test
dbt docs generate && dbt docs serve
```

### Task 3 — Run YOLO detection

```powershell
python src\yolo_detect.py
```

### Task 4 — Start the analytical API

```powershell
uvicorn api.main:app --reload --host 0.0.0.0 --port 8000
# Visit: http://localhost:8000/docs
```

### Task 5 — Launch Dagster orchestration UI

```powershell
dagster dev -f pipeline.py
# Visit: http://localhost:3000
```

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/reports/top-products?limit=10` | Most mentioned products across all channels |
| GET | `/api/channels/{channel_name}/activity` | Posting trends for a specific channel |
| GET | `/api/search/messages?query=paracetamol&limit=20` | Full-text message search |
| GET | `/api/reports/visual-content` | Image usage statistics by channel |
| GET | `/health` | API health check |

Full interactive docs: `http://localhost:8000/docs`

---

## Key Dates

| Milestone | Date / Time (UTC) |
|-----------|------------------|
| Challenge Introduction | Wed 24 Jun 2026, 10:30 AM |
| **Interim Submission** (Tasks 1 & 2) | **Sun 28 Jun 2026, 8:00 PM** |
| **Final Submission** (All tasks) | **Tue 30 Jun 2026, 8:00 PM** |

---

## Support

- **Slack:** `#all-week8`
- **Office Hours:** Mon–Fri, 08:00–15:00 UTC
- **Tutors:** Kerod · Mahbubah · Feven
