# Project Celestia — Complete Study Notes & Interview Prep Guide

> **Read This First:** Instead of reading 25+ source files across `src/`, `db/`, `pipelines/`, `landing/`, and `tests/`, this single guide explains the entire **AI-Powered Data Pipeline Root Cause Analysis & Recovery Assistant (Celestia)** in plain English—covering core RCA algorithms, bug fixes, production security, scalability architecture, FastAPI + async workers, Docker isolation, live UI, real-database wiring, and last-minute interview Q&A.

---

## 1. Pitch Section (Memorize Before Any Presentation or Interview)

### 30-Second Elevator Pitch
> "I built **Celestia**, a production-hardened Data Reliability & Automated Recovery platform for data pipelines. When an upstream job drops rows or breaks a schema, downstream tables cascade into alerts and engineers waste 45 minutes guessing which job broke first. Celestia models jobs and datasets as a bipartite NetworkX DAG, combines Tukey IQR checks and cached Isolation Forest ML to pinpoint the true root cause in **6.7 milliseconds** with **100% Top-1 accuracy**, builds a verified JSON contract so the LLM never hallucinates, and dispatches RBAC-authorized, audit-logged cascading recoveries through an API + async worker queue."

### 2-Minute Resume / Project Walkthrough
> "In real data stacks like Airflow, dbt, or Snowflake, one upstream failure creates a storm of downstream alerts across 5 to 10 tables. Sending raw logs directly to an LLM fails because an LLM doesn't know DAG topology or historical traffic baselines.
>
> My core rule was: **'The LLM is the narrator, not the detective.'**
>
> So I built a layered, decoupled architecture backed by PostgreSQL:
> 1. **Pipeline Simulator & Fault Injector** (`data/generator.py`, `pipelines/run_pipeline.py`) that logs job runs (`job_execution_logs`) and daily profiles (`dataset_snapshots`).
> 2. **Bipartite DAG Engine** (`src/graph/pipeline_graph.py`) in NetworkX separating *jobs* from *datasets* so we can trace both upstream culprits and downstream blast radius.
> 3. **Statistical Monitoring & Incident Deduplication** (`src/monitoring/checks.py`, `src/monitoring/monitor.py`) running 4 checks (Freshness SLA, MD5 Schema Drift, weekday/weekend Tukey IQR Row Counts, and Null Rate Spikes) with PostgreSQL partial-unique-index deduplication (`idx_incidents_open_dedup`) so repeat checks don't spam duplicate open tickets.
> 4. **Bounded, Watermark-Cached Isolation Forest ML** (`src/anomaly/isolation_forest.py`) scanning a bounded window (`limit=120`) and caching by `(MAX(execution_id), COUNT(*))` watermark, cutting average diagnosis latency from **1.22 seconds down to 6.7 ms**.
> 5. **5-Factor Root Cause Scoring & Zero-Hallucination Packager** (`src/rca/engine.py`, `evidence_packager.py`, `src/llm/assistant.py`) producing ranked causes and sanitized executive briefings.
> 6. **Production Control Plane, Security & Recovery Tier** (`src/api/app.py`, `src/worker/tasks.py`, `src/security/`, `src/recovery/recovery_engine.py`, `src/dashboard/app.py`): PBKDF2-SHA256 authentication, 3-role RBAC (`viewer`/`operator`/`admin`), account lockout, secret redaction, immutable `audit_events` logging, `ThreadedConnectionPool`, `MAX_RETRIES = 3` safety gates, and an async PostgreSQL `FOR UPDATE SKIP LOCKED` worker queue with Docker isolation where the frontend UI holds zero database credentials.
>
> Across our **15-trial benchmark** and **11-test security/E2E pytest suite**, Celestia achieved **100% Top-1 RCA accuracy (10/10)**, **0% false positives (0/5)**, **100% blast-radius precision & recall**, and **6.7 ms mean diagnosis time**."

### Two Short Resume Bullet Points (XYZ Format with Numbers)
* **Engineered an Autonomous Data Pipeline RCA & Anomaly Platform:** Built a bipartite NetworkX DAG + 5-factor scoring engine with bounded watermark-cached Isolation Forest ML and pooled PostgreSQL storage, achieving **100% Top-1 root-cause accuracy** across **15 benchmark trials**, **0.0% false positives**, and cutting diagnosis latency to **6.7 ms** (from manual ~45-minute log triage).
* **Architected a Decoupled, Zero-Trust Recovery Control Plane:** Built a FastAPI service, `FOR UPDATE SKIP LOCKED` Postgres async worker queue, RBAC (`viewer`/`operator`/`admin`) with PBKDF2-SHA256 + lockout, immutable `audit_events`, and a DB-isolated Dockerized Streamlit console verified across **11 automated security, API, and E2E recovery tests**.

---

## 2. The Problem & Simple Mental Model

### What Goes Wrong in Real Data Pipelines?
Imagine a 3-step factory line:
1. **Job A (`job_ingest_customers`)** loads `raw.customers` -> saves `clean.customers`
2. **Job B (`job_ingest_orders`)** loads `raw.orders` -> saves `clean.orders`
3. **Job C (`job_build_sales_summary`)** joins `clean.customers` + `clean.orders` -> builds `analytics.customer_sales_summary`

Now suppose **Job B breaks** (e.g., `raw_orders` has 60% NULL revenue, or the orders file is missing):
* `clean.orders` breaks or goes stale.
* `analytics.customer_sales_summary` (Job C) fails or gets skipped.
* Suddenly alerts fire on `raw.orders`, `clean.orders`, `analytics.customer_sales_summary`, and `Job C` all at once.
* Feeding raw error logs to ChatGPT blames **Job C** (`job_build_sales_summary`) because Job C crashed during the join—missing the true upstream root cause (**Job B**).

### The Simple 6-Character Analogy
1. **The Security Guards (`checks.py` + `monitor.py`):** Check every table for stale timestamps, missing rows, weird NULLs, or schema changes—and deduplicate active tickets so one broken run doesn't open 50 duplicate alerts.
2. **The Forensic Detective (`pipeline_graph.py` + `isolation_forest.py` + `engine.py`):** Traces the dependency map, reads priority-ranked logs across retries, checks cached ML telemetry, and scores suspects out of 100 points.
3. **The Brief Writer (`evidence_packager.py` + `assistant.py`):** Consumes *only* the verified JSON evidence contract and redacts any leaked passwords/keys before summarizing.
4. **The Safety-Gated Surgeon (`recovery_engine.py`):** Enforces preconditions (disk source exists, `MAX_RETRIES < 3`), RBAC approval, dependency-ordered cascade (`Job B -> Job C`), and Stage 4 verification checks before resolving.
5. **The Dispatcher & Async Worker (`src/api/app.py` + `src/worker/tasks.py`):** Ensures UI requests don't freeze the browser and two engineers clicking "Recover" at once only queue **one** recovery task.
6. **The Security Warden (`src/security/` + `db/connection.py`):** Handles salted PBKDF2 hashing, lockouts, RBAC checks, immutable `audit_events`, SSL/pooled DB connections, and isolated thin-client UI access.

---

## 3. Complete Industry-Ready Architecture & Flow

```
   [Landing Showcase (landing/ on :8080)]  ──► Links to Console (:8501)
   [Thin Streamlit Console (src/dashboard/app.py on :8501)]
      │  (Zero DB credentials in API/Docker mode; Bearer token in session)
      ▼  HTTP + Bearer JWT-style HMAC-SHA256 Token (CelestiaAPIClient)
   [FastAPI Control Plane (src/api/app.py on :8000)]
      │  • Rate Limiter (SlidingWindowRateLimiter -> HTTP 429)
      │  • Security Headers (nosniff, DENY, no-store, no-referrer)
      │  • RBAC Check (viewer | operator | admin) + Immutable Audit Log
      │
      ├──► /api/v1/incidents, /lineage, /logs, /audit, /readyz
      └──► POST /api/v1/incidents/{id}/recover (HTTP 202 Accepted)
                │
                ▼ Inserts into recovery_tasks (Unique active incident guard)
   [PostgreSQL Metadata & Control Plane (7 Tables, ThreadedConnectionPool)]
      │  pipeline_jobs | job_execution_logs | dataset_snapshots | incidents
      │  auth_users    | audit_events       | recovery_tasks
      │
      ▲ Claims next queued job via FOR UPDATE SKIP LOCKED
   [Async Worker Queue Daemon (src/worker/tasks.py)]
      │  • Runs RecoveryEngine (Stage 3 Cascade + Stage 4 Verification)
      │  • Marks task succeeded/failed & records audit_events
```

---

## 4. File-by-File Guide (Core + Industry Hardening Upgrades)

### A. Database Pool, Schema & Initialization (`db/`)
1. **[`db/connection.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/db/connection.py)**
   * **Thread-Safe Pooling:** Uses `psycopg2.pool.ThreadedConnectionPool` (`DB_POOL_MIN`..`DB_POOL_MAX`) + `connection_ctx()` context manager that automatically **commits or rolls back** on exceptions and returns healthy connections to the pool (preventing connection exhaustion and poisoned transactions).
   * **Safe URL Construction & SSL:** Builds SQLAlchemy `QueuePool` (`pool_pre_ping=True`, `pool_recycle=1800`) via `URL.create()` (safe with `@`, `:`, `#` in passwords; zero raw string DSN injection) and configures `DB_SSLMODE` + `statement_timeout` (`30000 ms`).
   * **Production Fail-Fast + Thin-Client Lazy Init:** Validates `DB_PASSWORD != "123"`, TLS `sslmode`, and `AUTH_TOKEN_SECRET >= 32 chars` lazily inside pool acquisition / `validate_runtime_config()`—critical so thin UI containers importing constants don't crash without DB credentials!
   * **Helpers:** `fetch_all()` (read-only rollback context), `execute()`, `execute_returning()`, `fetch_one_returning()` (committed dict return), `pool_health()`, and `close_pool()`.
2. **[`db/schema.sql`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/db/schema.sql)** & **[`db/init_db.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/db/init_db.py)**
   * Idempotent schema creating **7 PostgreSQL tables** (destructive wipes stay isolated in [`db/reset_dev_db.sql`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/db/reset_dev_db.sql)):
     1. `pipeline_jobs`: Registry of jobs, JSONB inputs/outputs, SLA duration, and `is_active`.
     2. `job_execution_logs`: Every run (`started_at`, `ended_at`, computed `duration_seconds`, `status`, row counts, `error_type`, `schema_fingerprint`) + composite index `idx_execlog_job_date_started`.
     3. `dataset_snapshots`: Daily profiles (`row_count`, `is_weekend`, `null_rates`, `schema_fingerprint`, `schema_snapshot`, `execution_id`, `created_at`).
     4. `incidents`: Ticket lifecycle (`ranked_causes`, `evidence_package`, briefings, `resolved_at`, `resolved_by`) + partial unique index **`idx_incidents_open_dedup`** preventing duplicate open alerts per `(run_date, trigger_type, affected_datasets)`.
     5. `auth_users`: User identities, RBAC `role`, salted PBKDF2-SHA256 hash, `is_active`, `failed_attempts`, `locked_until`.
     6. `audit_events`: Append-only security & operational event log (`actor`, `actor_role`, `action`, `resource_type`, `resource_id`, `outcome`, sanitized `details` JSONB).
     7. `recovery_tasks`: Transactional async queue (`queued`, `running`, `succeeded`, `failed`), `worker_id`, `attempts`, and partial unique index **`idx_recovery_tasks_active_incident`** enforcing at most 1 active task per incident.

---

### B. Security, Auth, RBAC & Sanitization (`src/security/`)
1. **[`src/security/auth.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/security/auth.py)**
   * **Password Hashing:** Salted `PBKDF2-HMAC-SHA256` (`600,000` iterations, random 16-byte salt, minimum length 10, `hmac.compare_digest` verification). Zero hardcoded default accounts in source code!
   * **First-Admin Bootstrap Guard:** `initialize_first_admin()` uses an exclusive table lock to bootstrap the first admin **only while `auth_users` has 0 rows**, permanently locking itself afterward (`PermissionError`).
   * **Lockout & RBAC:** Locks accounts for `AUTH_LOCKOUT_MINUTES` (`15m`) after `AUTH_MAX_FAILED_ATTEMPTS` (`5`), returns generic `"Invalid email or password."` to prevent email enumeration, enforces 3 roles (`viewer`, `operator`, `admin`), and logs denials (`rbac_denied`) to `audit_events`.
   * **Bearer Token Signing:** `issue_access_token()` and `verify_access_token()` issue stateless HMAC-SHA256 expiring tokens verified against live `is_active` user state.
   * **CLI Provisioning:** `python -m src.security.auth create-user --email ... --name ... --role admin`.
2. **[`src/security/audit.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/security/audit.py)**
   * `record_audit_event()` appends immutable events after scrubbing secrets via `sanitize_details()`.
3. **[`src/security/sanitizer.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/security/sanitizer.py)**
   * `redact_sensitive_text()` masks Postgres/SQLAlchemy DSN credentials (`postgresql://***:***@host`), `Bearer` tokens, API keys (`sk-...`, `AIza...`), and `password=/token=` query strings before persisting or sending to LLMs.

---

### C. Synthetic Data, Lineage DAG, Monitoring & Caching (`data/`, `pipelines/`, `src/graph/`, `src/monitoring/`, `src/anomaly/`)
1. **[`data/generator.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/data/generator.py)** & **[`pipelines/run_pipeline.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/pipelines/run_pipeline.py)**
   * Generates `~10,000` weekday customers (`0.6x` weekend scaling) and `~45,000` orders with 5 injected faults (`row_drop`, `null_spike`, `schema_drift`, `missing_file`, `duplicate`).
   * `save_dataset_snapshot()` refreshes both `execution_id` and `created_at = NOW()` on `ON CONFLICT DO UPDATE` so recovery re-runs properly refresh freshness timestamps.
2. **[`src/graph/pipeline_graph.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/graph/pipeline_graph.py)**
   * NetworkX bipartite DAG (`8 nodes, 7 edges` in default pipeline) with thread-safe `RLock`, `refresh_if_stale(ttl_seconds=60)`, and sanitized Mermaid output (`to_mermaid()`).
3. **[`src/monitoring/checks.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/monitoring/checks.py)** & **[`src/monitoring/monitor.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/monitoring/monitor.py)**
   * 4 pure checks: timestamp `check_freshness()` (including same-calendar-date SLA checks with explicit `as_of_time`), sorted-latest MD5 `check_schema_drift()`, weekday/weekend-aware Tukey IQR `check_row_count()` (`15%` noise guard), and `check_null_rates()`.
   * `get_monitored_datasets()` merges `pipeline_jobs` output tables dynamically; `_record_or_update_incident()` deduplicates active incidents via `ON CONFLICT` and increments `occurrence_count`.
4. **[`src/anomaly/isolation_forest.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/anomaly/isolation_forest.py)**
   * **Bounded History & Watermark LRU Cache:** Queries at most `history_limit=120` recent runs per job (avoiding unbounded table scans) and caches trained Isolation Forest results per `(job_id, contamination, history_limit, min_samples, before_date, max_execution_id, sample_count)`. When no new job executions occurred within the 120s TTL, repeated incident checks return in `< 1 ms` without refitting!

---

### D. Root Cause Ranking, Controlled Recovery & API/Worker Tier (`src/rca/`, `src/llm/`, `src/recovery/`, `src/api/`, `src/worker/`)
1. **[`src/rca/engine.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/rca/engine.py)** & **[`src/rca/evidence_packager.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/rca/evidence_packager.py)**
   * Scores suspect jobs `0–100` (`+25` upstream/root-source consumer, `+35` failed / `+25` partial / `+10` skipped, `+20` lineage-scoped anomaly output, `+10` ML flag, `+10` earliest-in-chain failure).
   * `_select_relevant_execution_with_index()` preserves accurate run numbers across retries (`run 2 of 4`), and `EvidencePackager` uses matching chronological failure-priority lookup for exact log excerpts.
   * [`src/llm/assistant.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/llm/assistant.py) enforces `generate_briefing` RBAC permission, sanitizes all evidence fields with `redact_sensitive_text()`, and records `briefing_generated` in `audit_events`.
2. **[`src/recovery/recovery_engine.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/recovery/recovery_engine.py)**
   * **Stage 2 Safety Gates:** Validates DAG membership, enforces **`MAX_RETRIES = 3`** anti-retry-loop guard per `(job_id, run_date)`, blocks missing-file retries before source restoration, and warns on `schema_drift`.
   * **Stage 3 & 4:** Enforces RBAC (`execute_recovery`, and `admin_override` + explicit justification `>= 5 chars` for `admin_force_recovery`), records audit events (`recovery_blocked`, `recovery_executed`, `admin_override`), and verifies **all 4 checks** (`check_freshness` + row count + null rates + schema drift) plus `bool(execution_results)` before setting `status = 'resolved'`.
3. **[`src/api/app.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/api/app.py)** & **[`src/worker/tasks.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/worker/tasks.py)**
   * FastAPI service exposing health/readiness probes (`/healthz`, `/readyz`), RBAC endpoints, sliding-window rate limits, HTTP security headers, and `POST /api/v1/incidents/{id}/recover` returning **`202 Accepted`** with active-task deduplication.
   * `src/worker/tasks.py` pulls queued jobs safely across multiple workers via PostgreSQL `FOR UPDATE SKIP LOCKED`.

---

### E. Console UI, Showcase Landing Page & Docker Stack (`src/dashboard/`, `landing/`, `Dockerfile`)
1. **[`src/dashboard/app.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/dashboard/app.py)** & **[`src/api/client.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/api/client.py)**
   * Styled with **Warm Architectural Paper (`#f6f3ec`) + Deep Obsidian (`#141519`) + Signal Ember (`#d9480f`)** matching [`landing/`](file:///x:/Projects/Data%20Pipeline%20Root%20Cause%20Analysis%20&%20Recovery%20Assistant/landing/index.html) (`Instrument Serif`, `IBM Plex Sans`, `JetBrains Mono`).
   * **5 Tabs:** `Incidents & Remediation`, `Lineage DAG` (`html.escape()` protected), `Execution Logs`, **`Audit & Health`** (`pool_health()` metrics + append-only `audit_events`), and `Fault Simulator` (disabled in `ENVIRONMENT=production` & restricted to `admin`).
   * **Security & Decoupling:** Fail-closed sign-in gate (auto-shows first-admin bootstrap only when 0 users exist), locked verified approver identity (no spoofable email textbox), and automatic **API Thin-Client mode** whenever `CELESTIA_API_URL` is configured (Streamlit uses zero Postgres connections in API mode).
2. **[`Dockerfile`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/Dockerfile)** & **[`docker-compose.yml`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/docker-compose.yml)**
   * Multi-stage Python 3.13 build running under non-root `celestia` (`UID 10001`).
   * 5 Compose services: `postgres`, `api`, `worker`, `ui` (receives **only `CELESTIA_API_URL=http://api:8000`**, zero DB secrets), and `landing` (`nginx:1.27-alpine`).

---

### F. Verified Benchmark & Suite Numbers (`tests/`)

| Verification Check / Metric | Latest Measured Result | Source |
|---|---|---|
| **Pytest Full Verification Suite** | **11 / 11 Passed (`VERDICT: PASS`)** | `tests/test_api_and_worker.py`, `test_security_and_scalability.py`, `test_end_to_end_recovery.py`, `test_full_system_verification.py` |
| **System Health Check** | **17 / 17 Passed (100.0%)** | `tests/test_full_system_verification.py` |
| **Top-1 Root Cause Accuracy** | **100.0% (10/10)** | `tests/fault_injection/evaluate_system.py` |
| **Top-3 Root Cause Accuracy** | **100.0% (10/10)** | `tests/fault_injection/evaluate_system.py` |
| **False Positive Rate (FPR)** | **0.0% (0/5 clean baselines)** | `tests/fault_injection/evaluate_system.py` |
| **Blast Radius Precision & Recall** | **100.0% / 100.0%** | `tests/fault_injection/evaluate_system.py` vs ground-truth DAG |
| **Average Diagnosis Latency** | **6.7 ms** (after pooling + ML cache; was 1217 ms) | `tests/fault_injection/evaluate_system.py` |

---

## 5. How This Connects to Real Production Databases (Quick Guide)

Celestia separates its **control-plane database** (`pipeline_rca` PostgreSQL storing metadata/incidents/auth/audit/tasks) from the **business warehouse** being monitored:
1. **Control-Plane Postgres:** Point `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_SSLMODE=require`, and `AUTH_TOKEN_SECRET` in `.env` at RDS/Cloud SQL/Supabase and apply [`db/schema.sql`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/db/schema.sql).
2. **Real Pipeline Telemetry (`pipeline_jobs`, `job_execution_logs`, `dataset_snapshots`):** Insert your real `schema.table` DAG definitions into `pipeline_jobs` (`MONITORED_DATASETS` merges them dynamically via `get_monitored_datasets()`). Instead of pulling million-row tables into Pandas CSVs inside [`pipelines/run_pipeline.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/pipelines/run_pipeline.py), query warehouse SQL (`SELECT COUNT(*), SUM(CASE WHEN col IS NULL...)` and `information_schema.columns` sorted MD5 hash) using a **read-only** warehouse credential from Airflow/dbt hooks.
3. **Real Recovery Runners:** Swap the `if job_id == ...` dispatch inside [`src/recovery/recovery_engine.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/recovery/recovery_engine.py) for Airflow REST API / dbt Cloud / stored procedure triggers executed asynchronously by [`src/worker/tasks.py`](file:///x:/Projects/Data%20Pipeline%20Root Cause Analysis & Recovery Assistant/src/worker/tasks.py).

---

## 6. Quick Command Cheat Sheet

```bash
# 1. Initialize/migrate all 7 PostgreSQL tables & indexes idempotently
python db/init_db.py

# 2. Provision an operator or admin user via CLI
python -m src.security.auth create-user --email admin@company.com --name "Platform Admin" --role admin

# 3. Start decoupled stack components locally
python -m uvicorn src.api.app:app --host 127.0.0.1 --port 8000
python -m src.worker.tasks --poll-seconds 1.5
streamlit run src/dashboard/app.py --server.port 8501
python -m http.server 8080 --directory landing

# 4. Run full automated suite (security, API, worker, AppTest, E2E recovery, 17-point check)
python -m pytest -v

# 5. Run 15-trial fault-injection benchmark
python tests/fault_injection/evaluate_system.py
```

---

## 7. Last-Minute Prep Q&A (Architecture, ML, Bug Fixes & Production Hardening)

### Part A: Architecture & Core Concepts

**Q1: Why didn't you just send raw pipeline logs to an LLM (GPT/Gemini) to find the root cause?**  
**A:** LLMs do not inherently know DAG topology, execution order, or historical volume baselines, so sending raw logs causes hallucinations (e.g., blaming `job_build_sales_summary` when `job_ingest_orders` failed upstream). Deterministic NetworkX traversal, Tukey IQR statistics, and cached Isolation Forest prove the root cause mathematically first; the LLM only narrates a sanitized JSON contract from `EvidencePackager`.

**Q2: Why model *both* jobs and datasets as nodes in NetworkX instead of just job-to-job dependencies?**  
**A:** In data pipelines, **anomalies appear on datasets** (`clean.orders`), while **retries must run on jobs** (`job_ingest_orders`). A bipartite graph (`Dataset -> Job -> Dataset`) lets us traverse upstream from any broken dataset to suspect jobs (`get_upstream_ancestors`) and downstream from a broken job to its blast radius (`get_downstream_impact`).

**Q3: How does the RCA Engine avoid blaming downstream jobs when an upstream job fails?**  
**A:** Downstream jobs blocked by upstream failures log `'skipped'` (`+10 pts`) instead of `'failed'` (`+35 pts`) or `'partial_load_warning'` (`+25 pts`), Factor 3 scopes anomaly associations to lineage-connected datasets, and Factor 5 awards its `+10 pt` earliest-failure bonus only when `not upstream_failed`.

---

### Part B: Statistics, Machine Learning & Algorithms

**Q4: Why Tukey IQR fences instead of Mean +/- Standard Deviation (Z-score)?**  
**A:** Mean and standard deviation are inflated by past outages, widening thresholds and hiding real future drops. Tukey's IQR (`Q1 - 1.5*IQR` to `Q3 + 1.5*IQR`) uses the middle quartiles, supplemented by a `15%` deviation noise floor (`pct_change < 15.0`), producing a `0.0%` false-positive rate.

**Q5: How do you prevent weekend false alarms when customer volume naturally drops?**  
**A:** `_get_snapshot_history(..., same_day_type=True)` compares weekdays against weekdays and weekends (`0.6x` volume) against weekends.

**Q6: Why add Isolation Forest ML alongside univariate checks?**  
**A:** `checks.py` checks static dataset outputs; `JobExecutionAnomalyDetector` models multi-dimensional execution runtime (`rows_written`, `duration_safe`, `throughput`) so silent runtime degradations (e.g., 10x slower throughput on `'success'`) still get flagged.

**Q7: How do you scale Isolation Forest so diagnosis stays under 10 ms instead of ~1.2 seconds?**  
**A:** Two optimizations in `src/anomaly/isolation_forest.py`:
1. Queries a bounded descending window (`history_limit=120`) using composite index `idx_execlog_job_date_started` instead of scanning unbounded history.
2. Uses a thread-safe LRU/TTL cache keyed by `(MAX(execution_id), COUNT(*))` watermark—when multiple anomalies alert on the same date, cached evaluations return without retraining scikit-learn, dropping benchmark diagnosis time from **1217 ms to 6.7 ms**.

**Q8: How do you detect Schema Drift without scanning rows?**  
**A:** Sorting `(column_name: dtype)` pairs and computing a 32-char MD5 `schema_fingerprint` makes detection an `O(1)` hash comparison; only on mismatch do we inspect `schema_snapshot` JSON diffs.

---

### Part C: Engineering Edge Cases & Recovery Safety

**Q9: What happens if a job fails at 06:00 AM and retries later on the same date?**  
**A:** `engine.py` and `evidence_packager.py` keep all daily executions per job cleanly ordered by timestamp and select via `_select_relevant_execution_with_index()`, prioritizing `failed` > `partial_load_warning` > `skipped` > `latest` and reporting exact chronological indices (e.g., `run 2 of 4`).

**Q10: Explain your Recovery Engine's safety gates (`MAX_RETRIES`, `admin_force_recovery`, Stage 4).**  
**A:** `RecoveryEngine` validates: (1) DAG node exists, (2) failure count on `(target_job, run_date)` is below `MAX_RETRIES = 3` (anti-infinite-retry-loop guard), and (3) missing raw files are restored on disk. In Stage 4, it re-runs **all 4 checks** including `check_freshness` and verifies `bool(execution_results) and all(s == "success") and len(remaining_anomalies) == 0` (avoiding Python's `all([]) == True` trap). Forced bypasses require `admin_override` RBAC permission and an explicit `>= 5`-char justification logged to `audit_events`.

---

### Part D: Production Security, API & Scalability (New Interview Questions!)

**Q11: What happened when you ran `fetch_all("INSERT ... RETURNING")` in your database layer—why is that a critical trap?**  
**A:** Our read helper `fetch_all()` wraps `connection_ctx(commit=False)`, which rolls back at exit! So an `INSERT ... RETURNING` inside `fetch_all()` returns the new row and then silently rolls itself back. We caught this in tests and created a dedicated committed helper `fetch_one_returning()` (`commit=True`) for mutating `RETURNING` statements.

**Q12: How do you store passwords and authenticate API callers without external heavy dependencies?**  
**A:** User credentials in `auth_users` use OWASP-aligned salted `PBKDF2-HMAC-SHA256` (`600,000` iterations, random 16-byte salt, constant-time `hmac.compare_digest`), enforce account lockout (`5` failures -> `15m`), and API callers receive signed HMAC-SHA256 Bearer tokens (`issue_access_token()` / `verify_access_token()`) verified against expiry and live `is_active` DB status. Even first-admin setup (`initialize_first_admin()`) locks itself permanently once user #1 exists.

**Q13: How do you prevent two on-call engineers from accidentally running recovery twice on the same incident?**  
**A:** PostgreSQL enforces a partial unique index `idx_recovery_tasks_active_incident` (`UNIQUE (incident_id) WHERE status IN ('queued', 'running')`), and workers claim tasks atomically using `FOR UPDATE SKIP LOCKED`. A duplicate click returns HTTP `202` with `already_active: true` pointing to the existing task instead of spawning duplicate cascading jobs.

**Q14: Why separate `api`, `worker`, and `ui` into separate services/containers?**  
**A:**
1. **Least privilege:** In `docker-compose.yml`, the `ui` container only knows `CELESTIA_API_URL=http://api:8000`—it holds **zero `DB_HOST` or `DB_PASSWORD` credentials**, so compromising the frontend layer exposes no database secrets.
2. **Non-blocking scalability:** Long ETL re-runs execute asynchronously in stateless `worker` processes instead of tying up Streamlit/HTTP threads, and UI `approver` identity is bound cryptographically to the verified Bearer token rather than a spoofable textbox.
3. **Production guardrails:** When `ENVIRONMENT=production`, `db/connection.py` rejects default passwords / missing TLS / short `AUTH_TOKEN_SECRET`, and the Fault Simulator route/tab is hard-disabled.

**Q15: Why add an append-only `audit_events` table if `incidents` already stores `resolved_by`?**  
**A:** Updating columns in place on `incidents` overwrites history and doesn't track blocked attempts, failed logins, brute-force lockouts, RBAC `403` denials, diagnostic briefings, or admin overrides. Append-only `audit_events` captures every security and recovery action immutably with sanitized JSONB payloads (`redact_sensitive_text()`).
