# Celestia — AI-Powered Data Pipeline Root Cause Analysis & Recovery Platform

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%2B-336791.svg)](https://www.postgresql.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Control_Plane-009688.svg)](https://fastapi.tiangolo.com/)
[![NetworkX](https://img.shields.io/badge/NetworkX-DAG_Lineage-green.svg)](https://networkx.org/)
[![Scikit-Learn](https://img.shields.io/badge/Scikit--Learn-Isolation_Forest-orange.svg)](https://scikit-learn.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-Operations_Console-FF4B4B.svg)](https://streamlit.io/)
[![Benchmark Accuracy](https://img.shields.io/badge/Top--1_RCA_Accuracy-100%25-brightgreen.svg)]()

An industry-hardened Data Reliability Engineering control plane that moves beyond raw alerting: Celestia **mathematically proves which upstream job broke first**, computes downstream blast radius across a bipartite dependency DAG, enforces RBAC and safety preconditions, and orchestrates cascading recovery asynchronously through PostgreSQL `FOR UPDATE SKIP LOCKED` workers.

---

## Live Demo Walkthrough

![Celestia Interactive Walkthrough](docs/assets/celestia-demo.gif)

---

## Core Philosophy

> **The LLM is the narrator, not the detective.**
> Sending raw error logs directly to an LLM causes hallucinations (blaming downstream join failures instead of the upstream ingestion fault).
> Celestia proves root causes deterministically first using **NetworkX graph traversal**, **weekday/weekend Tukey IQR baselines**, and **watermark-cached Isolation Forest ML**, then restricts diagnostic briefings strictly to a sanitized JSON evidence contract (`EvidencePackager`).

---

## Product Screenshots

| Landing Showcase & Interactive Triage Workbench | Empirical Benchmark & Rubric |
|---|---|
| ![Landing Hero Showcase](docs/assets/01-landing-hero.png) | ![Benchmark Metrics and Checks](docs/assets/02-landing-benchmark.png) |

| Fail-Closed Operator Sign-In Gate (`PBKDF2` + Lockout) | Incident Triage Console & Remediation Preconditions |
|---|---|
| ![Operator Sign-In Gate](docs/assets/03-console-auth-gate.png) | ![Incident Triage Console](docs/assets/04-console-triage.png) |

| Topological Lineage Architecture SVG (`PipelineGraph.to_svg()`) | Connection Pool Telemetry & Append-Only Audit Log |
|---|---|
| ![Lineage DAG View](docs/assets/05-console-lineage.png) | ![Audit Events and Pool Health](docs/assets/06-console-audit-health.png) |

| FastAPI Control Plane & OpenAPI Endpoints (`/docs`) |
|---|
| ![FastAPI Swagger Docs](docs/assets/07-api-docs.png) |

---

## System Architecture

```mermaid
flowchart TD
    Landing["Landing Showcase (landing/ :8080)"] --> Console["Thin Streamlit Console (:8501)\nZero DB Secrets in API Mode"]
    Console -->|"HMAC-SHA256 Bearer Token\nCelestiaAPIClient"| API["FastAPI Control Plane (:8000)\nRate Limiting · RBAC · Security Headers"]
    API --> PG[("PostgreSQL Pooled Store (7 Tables)\npipeline_jobs · job_execution_logs · dataset_snapshots\nincidents · auth_users · audit_events · recovery_tasks")]
    API -->|"HTTP 202 Enqueue\nActive-Incident Dedup"| PG
    Worker["Async Worker Daemon\nFOR UPDATE SKIP LOCKED"] <-->|"Claims & Executes Cascade"| PG
    Monitor["Monitoring & RCA Engines\n4 Checks · NetworkX DAG · Cached Isolation Forest"] <--> PG
    Monitor -->|"5-Factor Evidence Score + Sanitized JSON"| Worker
```

---

## Empirical Benchmark & Test Verification

Evaluated across 15 randomized fault-injection and clean baseline trials plus 11 automated security, API, worker, UI `AppTest`, and E2E lifecycle tests:

| Metric | Measured Result | Verification Source |
|---|---|---|
| **Top-1 Root Cause Accuracy** | **100.0%** (10/10 fault trials) | `tests/fault_injection/evaluate_system.py` |
| **Top-3 Root Cause Accuracy** | **100.0%** (10/10 fault trials) | `tests/fault_injection/evaluate_system.py` |
| **False Positive Rate (FPR)** | **0.0%** (0/5 clean baselines) | `tests/fault_injection/evaluate_system.py` |
| **Mean Diagnosis Latency** | **6.7 ms** *(vs ~45m manual triage)* | Bounded history + watermark-cached Isolation Forest |
| **Blast Radius Precision / Recall** | **100.0% / 100.0%** | Ground-truth bipartite DAG evaluation |
| **Automated Verification Suite** | **11 / 11 Passed (`VERDICT: PASS`)** | `python -m pytest -v` |
| **System Health Check** | **17 / 17 Passed (100.0%)** | `tests/test_full_system_verification.py` |

---

## Production Hardening & Technology Stack

- **Control-Plane API & Async Queue:** FastAPI, Uvicorn, Pydantic v2, sliding-window rate limiter (`429`), security response headers, PostgreSQL `FOR UPDATE SKIP LOCKED` worker consumer (`src/worker/tasks.py`), active-task unique index deduplication.
- **Database & Security:** PostgreSQL 16+ via `ThreadedConnectionPool` and SQLAlchemy `QueuePool` (`URL.create()`, SSL enforcement, statement timeout), OWASP salted `PBKDF2-HMAC-SHA256` (`600,000` iterations), failed-login lockout, 3-tier RBAC (`viewer`, `operator`, `admin`), immutable append-only `audit_events`, and secret/DSN redaction (`redact_sensitive_text()`).
- **RCA & ML Engine:** NetworkX bipartite DAG (`PipelineGraph`), day-typed Tukey IQR row-count & null-rate checks, timestamp freshness SLA, `O(1)` MD5 schema fingerprinting, and bounded LRU-cached Scikit-Learn `IsolationForest`.
- **Frontend & Containerization:** Warm Editorial + Deep Obsidian console (`src/dashboard/app.py`), interactive HTML/SVG showcase (`landing/`), multi-stage non-root `Dockerfile` (`USER celestia`), and DB-isolated `docker-compose.yml`.

---

## Quick Start Guide

### Option A: Run Locally (Python + PostgreSQL)

1. **Install dependencies and configure environment:**
   ```bash
   pip install -r requirements.txt
   cp .env.example .env
   ```
2. **Initialize all 7 idempotent tables & indexes, backfill baseline history, and create an admin account:**
   ```bash
   python db/init_db.py
   python pipelines/backfill_history.py
   python -m src.security.auth create-user --email admin@company.com --name "Platform Admin" --role admin
   ```
3. **Start the decoupled stack:**
   ```bash
   # Terminal 1: FastAPI Control Plane (http://localhost:8000/docs)
   python -m uvicorn src.api.app:app --host 127.0.0.1 --port 8000

   # Terminal 2: Async Recovery Worker Consumer
   python -m src.worker.tasks --poll-seconds 1.5

   # Terminal 3: Operations Console (http://localhost:8501)
   streamlit run src/dashboard/app.py --server.port 8501

   # Terminal 4 (Optional): Product Showcase Landing Page (http://localhost:8080)
   python -m http.server 8080 --directory landing
   ```

### Option B: Containerized Stack (`docker-compose.yml`)

```bash
cp .env.example .env
# Edit .env with strong DB_PASSWORD and AUTH_TOKEN_SECRET (>= 32 chars)
docker compose up --build -d
```
In Compose mode, the Streamlit `ui` container runs strictly as a thin HTTP client (`CELESTIA_API_URL=http://api:8000`) with zero PostgreSQL credentials mounted.

---

## Verification & Study Guide

```bash
# Run full security, API, worker, AppTest UI, E2E recovery & 17-point verification suite
python -m pytest -v

# Run 15-trial fault-injection benchmark (Top-1, FPR, Blast Radius, Latency)
python tests/fault_injection/evaluate_system.py
```

For a simplified end-to-end walkthrough of every module, database table, and interview Q&A, read [`STUDY_NOTES.md`](STUDY_NOTES.md).
