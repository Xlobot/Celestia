"""
FastAPI Control Plane, Worker Queue & Thin-UI Isolation Test Suite
===================================================================
Verifies:
  1. Health/readiness probes and HTTP security response headers
  2. Stateless HMAC Bearer tokens, expiration/tamper rejection, and rate limiting
  3. RBAC HTTP status codes across Viewer, Operator, and Admin roles
  4. Safety-blocked 409 conflict -> 202 enqueue -> deduplication -> worker execution -> resolved
  5. Decoupled Streamlit UI runs in API mode with zero PostgreSQL imports/calls
  6. Production Docker & compose container isolation invariants
"""

from datetime import date
import os
from pathlib import Path
import sys
import traceback
from unittest.mock import patch

from fastapi import HTTPException
from fastapi.testclient import TestClient
import pytest
from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from data.generator import generate_data
from db.connection import execute, execute_returning, fetch_all
from pipelines.run_pipeline import run_pipeline
from src.api.app import SlidingWindowRateLimiter, app, login_rate_limiter, mutation_rate_limiter
from src.security.auth import create_or_update_user, issue_access_token, verify_access_token
from src.worker.tasks import get_task, process_one


def test_health_headers_tokens_and_rate_limiter():
    """Verify FastAPI health probes, response headers, Bearer tokens, and sliding-window limiter."""
    client = TestClient(app)

    r_health = client.get("/healthz")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "ok"
    assert r_health.headers.get("X-Content-Type-Options") == "nosniff"
    assert r_health.headers.get("X-Frame-Options") == "DENY"

    r_ready = client.get("/readyz")
    assert r_ready.status_code == 200
    assert r_ready.json()["status"] == "ready"
    assert r_ready.json()["pool"]["reachable"] is True

    # Unauthenticated protected access fails with 401
    r_anon = client.get("/api/v1/kpis")
    assert r_anon.status_code == 401
    assert r_anon.headers.get("Cache-Control") == "no-store"

    # Rate limiter enforces cap cleanly
    limiter = SlidingWindowRateLimiter(max_requests=3, window_seconds=60)
    limiter.check("127.0.0.1:auth")
    limiter.check("127.0.0.1:auth")
    limiter.check("127.0.0.1:auth")
    with pytest.raises(HTTPException) as exc_info:
        limiter.check("127.0.0.1:auth")
    assert exc_info.value.status_code == 429

    # Tampered tokens are rejected cleanly
    assert verify_access_token("not.a.valid.token") is None
    fake_user = {"user_id": 999999, "email": "ghost@celestia.local", "display_name": "Ghost", "role": "admin"}
    tok, _ = issue_access_token(fake_user)
    assert verify_access_token(f"{tok}tamper") is None


def test_api_rbac_enqueue_dedup_and_worker_execution():
    """Verify full API -> 409 precondition -> 202 queued -> active dedup -> worker execution."""
    client = TestClient(app)
    login_rate_limiter.reset()
    mutation_rate_limiter.reset()

    viewer_email = "pytest_api_viewer@celestia.local"
    op_email = "pytest_api_op@celestia.local"
    admin_email = "pytest_api_admin@celestia.local"
    test_emails = [viewer_email, op_email, admin_email]

    test_date = date(2099, 4, 20)
    date_str = test_date.strftime("%Y%m%d")
    raw_orders_path = PROJECT_ROOT / "data" / "raw" / f"raw_orders_{date_str}.csv"
    clean_orders_path = PROJECT_ROOT / "data" / "processed" / f"clean_orders_{date_str}.csv"
    raw_cust_path = PROJECT_ROOT / "data" / "raw" / f"raw_customers_{date_str}.csv"
    clean_cust_path = PROJECT_ROOT / "data" / "processed" / f"clean_customers_{date_str}.csv"
    summary_path = PROJECT_ROOT / "data" / "processed" / f"customer_sales_summary_{date_str}.csv"

    execute("DELETE FROM incidents WHERE run_date = %s", (test_date,))
    execute("DELETE FROM dataset_snapshots WHERE snapshot_date = %s", (test_date,))
    execute("DELETE FROM job_execution_logs WHERE run_date = %s", (test_date,))
    for fp in (raw_orders_path, clean_orders_path, raw_cust_path, clean_cust_path, summary_path):
        if fp.exists():
            fp.unlink()

    # Run authentic missing_file failure so clean.customers exists while orders failed
    generate_data(scenario="missing_file", run_date=test_date, seed=42)
    run_pipeline(test_date)

    try:
        create_or_update_user(viewer_email, "API Viewer", "viewer", "ViewerPass!2026", actor="pytest")
        create_or_update_user(op_email, "API Operator", "operator", "OperatorPass!2026", actor="pytest")
        create_or_update_user(admin_email, "API Admin", "admin", "AdminPass!2026", actor="pytest")

        v_tok = client.post("/api/v1/auth/login", json={"email": viewer_email, "password": "ViewerPass!2026"}).json()["access_token"]
        o_tok = client.post("/api/v1/auth/login", json={"email": op_email, "password": "OperatorPass!2026"}).json()["access_token"]
        a_tok = client.post("/api/v1/auth/login", json={"email": admin_email, "password": "AdminPass!2026"}).json()["access_token"]

        v_hdr = {"Authorization": f"Bearer {v_tok}"}
        o_hdr = {"Authorization": f"Bearer {o_tok}"}
        a_hdr = {"Authorization": f"Bearer {a_tok}"}

        # Open missing_file incident cleanly
        inc_id = execute_returning(
            "INSERT INTO incidents (run_date, trigger_type, severity, affected_datasets, status) "
            "VALUES (%s, 'missing_file', 'high', '[\"clean.orders\"]', 'open') RETURNING incident_id",
            (test_date,),
        )

        # Viewer reads KPIs, incidents & lineage, but is blocked from mutations (403)
        assert client.get("/api/v1/kpis", headers=v_hdr).status_code == 200
        assert client.get("/api/v1/lineage", headers=v_hdr).status_code == 200
        assert client.post(f"/api/v1/incidents/{inc_id}/briefing", headers=v_hdr).status_code == 403
        assert client.post(f"/api/v1/incidents/{inc_id}/recover", headers=v_hdr, json={}).status_code == 403
        assert client.post(
            "/api/v1/simulator/run",
            headers=v_hdr,
            json={"run_date": str(test_date), "scenario": "normal"},
        ).status_code == 403

        # Operator cannot use force=true override (403) or simulator (403)
        assert client.post(
            f"/api/v1/incidents/{inc_id}/recover",
            headers=o_hdr,
            json={"force": True, "reason": "Unauthorized override"},
        ).status_code == 403
        assert client.post(
            "/api/v1/simulator/run",
            headers=o_hdr,
            json={"run_date": str(test_date), "scenario": "normal"},
        ).status_code == 403

        # Precondition gate rejects queueing normal recovery while source file is missing (409)
        r_blocked = client.post(f"/api/v1/incidents/{inc_id}/recover", headers=o_hdr, json={})
        assert r_blocked.status_code == 409

        # Restore data and run enqueue + deduplication + worker execution
        generate_data(scenario="normal", run_date=test_date, seed=42)

        r_enq_1 = client.post(f"/api/v1/incidents/{inc_id}/recover", headers=o_hdr, json={})
        assert r_enq_1.status_code == 202
        body_1 = r_enq_1.json()
        assert body_1["enqueued"] is True
        assert body_1["already_active"] is False
        task_id = body_1["task"]["task_id"]
        assert body_1["task"]["status"] == "queued"

        # Duplicate simultaneous trigger returns existing active task instead of queueing a second job
        r_enq_2 = client.post(f"/api/v1/incidents/{inc_id}/recover", headers=o_hdr, json={})
        assert r_enq_2.status_code == 202
        body_2 = r_enq_2.json()
        assert body_2["enqueued"] is False
        assert body_2["already_active"] is True
        assert body_2["task"]["task_id"] == task_id

        # Background worker dequeues and resolves the incident cleanly
        processed = process_one(worker_id="pytest-worker-01")
        assert processed is not None
        assert processed["task_id"] == task_id
        assert processed["status"] == "succeeded"

        r_task = client.get(f"/api/v1/tasks/{task_id}", headers=a_hdr)
        assert r_task.status_code == 200
        assert r_task.json()["status"] == "succeeded"
        assert r_task.json()["worker_id"] == "pytest-worker-01"

        db_inc = fetch_all("SELECT status, resolved_by FROM incidents WHERE incident_id = %s", (inc_id,))[0]
        assert db_inc["status"] == "resolved"
        assert db_inc["resolved_by"] == op_email
    finally:
        for fp in (raw_orders_path, clean_orders_path, raw_cust_path, clean_cust_path, summary_path):
            if fp.exists():
                fp.unlink()
        execute("DELETE FROM incidents WHERE run_date = %s", (test_date,))
        execute("DELETE FROM dataset_snapshots WHERE snapshot_date = %s", (test_date,))
        execute("DELETE FROM job_execution_logs WHERE run_date = %s", (test_date,))
        execute("DELETE FROM auth_users WHERE email = ANY(%s)", (test_emails,))
        execute("DELETE FROM audit_events WHERE actor = ANY(%s)", (test_emails + ["pytest"],))


def test_thin_ui_mode_has_zero_db_dependency_and_docker_isolation():
    """Verify Streamlit UI talks cleanly via CelestiaAPIClient without opening Postgres and verify Docker setup."""
    test_client = TestClient(app)

    api_calls: list[tuple[str, str]] = []

    def fake_requests(method, url, headers=None, params=None, json=None, timeout=15.0):
        path = url.replace("http://test-api", "")
        api_calls.append((method, path))
        return test_client.request(method, path, headers=headers, params=params, json=json)

    from db import connection as db_conn
    orig_get_pool = db_conn._get_pool

    def guarded_get_pool():
        for frame in traceback.extract_stack():
            normalized = frame.filename.replace("\\", "/")
            if normalized.endswith("src/dashboard/app.py"):
                raise AssertionError(f"Thin UI called DB directly from {frame.filename}:{frame.lineno}")
        return orig_get_pool()

    op_email = "pytest_thin_ui@celestia.local"
    try:
        create_or_update_user(op_email, "Thin UI Operator", "operator", "ThinUiPass!2026", actor="pytest")
        with patch.dict(os.environ, {"CELESTIA_API_URL": "http://test-api", "ENVIRONMENT": "production"}):
            with patch("requests.request", side_effect=fake_requests):
                with patch("db.connection._get_pool", side_effect=guarded_get_pool):
                    at = AppTest.from_file("src/dashboard/app.py", default_timeout=20).run()
                    assert not at.exception
                    at.text_input(key="auth_login_email").set_value(op_email)
                    at.text_input(key="auth_login_pw").set_value("ThinUiPass!2026")
                    at.button(key="btn_auth_login").click().run()
                    assert not at.exception
                    md = "\n".join(m.value for m in at.markdown)
                    assert "kpi-container" in md
                    assert "API" in md
                    assert any("Fault simulator is disabled" in str(w.value) for w in at.warning)
                    called_paths = {p for _, p in api_calls}
                    assert {"/api/v1/auth/status", "/api/v1/auth/login", "/api/v1/kpis", "/api/v1/incidents"}.issubset(called_paths)
    finally:
        execute("DELETE FROM auth_users WHERE email = %s", (op_email,))
        execute("DELETE FROM audit_events WHERE actor = ANY(%s)", ([op_email, "pytest"],))

    # Validate Dockerfile & docker-compose container isolation configuration
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "USER celestia" in dockerfile

    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "CELESTIA_API_URL: http://api:8000" in compose
    ui_section = compose.split("  ui:", 1)[1].split("  landing:", 1)[0]
    assert "DB_PASSWORD" not in ui_section
    assert "DB_HOST" not in ui_section
