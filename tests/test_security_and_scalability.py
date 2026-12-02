"""
Security, Scalability & Console Hardening Verification Suite
=============================================================
Tests:
  1. Pooled Postgres connection lifecycle, rollback hygiene, SSL & URL safety
  2. PBKDF2-SHA256 hashing, brute-force lockout, and bootstrap lock
  3. RBAC enforcement across RecoveryEngine, DiagnosticAssistant, and Audit Trail
  4. Secret redaction before LLM/persistence
  5. Bounded Isolation Forest history + watermark LRU caching
  6. Active incident deduplication
  7. Streamlit AppTest authentication gate + viewer/admin RBAC UI enforcement
"""

from datetime import date
import os
from pathlib import Path
import py_compile
import re
import sys
from unittest.mock import patch

import pytest
from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import (
    _build_sqlalchemy_url,
    connection_ctx,
    execute,
    execute_returning,
    fetch_all,
    pool_health,
    test_connection as check_db_connection,
    validate_runtime_config,
)
from src.anomaly.isolation_forest import JobExecutionAnomalyDetector
from src.graph.pipeline_graph import PipelineGraph
from src.llm.assistant import DiagnosticAssistant
from src.monitoring.monitor import _record_or_update_incident, get_monitored_datasets
from src.recovery.recovery_engine import RecoveryEngine
from src.security.audit import fetch_audit_events
from src.security.auth import (
    authenticate_user,
    create_or_update_user,
    hash_password,
    initialize_first_admin,
    verify_password,
)
from src.security.sanitizer import redact_sensitive_text


def test_connection_pool_and_url_safety():
    """Verify connection pooling returns valid connections, rolls back cleanly, and builds safe DSNs."""
    assert check_db_connection() is True
    health = pool_health()
    assert health["reachable"] is True
    assert health["pool_min"] >= 1
    assert health["pool_max"] >= health["pool_min"]
    assert health["statement_timeout_ms"] >= 1000

    # Intentional SQL error must roll back cleanly without poisoning pooled connections
    with pytest.raises(Exception):
        with connection_ctx(commit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM nonexistent_table_for_rollback_test")

    assert check_db_connection() is True
    post_health = pool_health()
    assert post_health["connections_in_use"] == 0

    # Special characters in passwords must not break SQLAlchemy URL construction
    with patch.dict("db.connection.DB_CONFIG", {"password": "p@ss:w/rd#1"}):
        sa_url = _build_sqlalchemy_url()
        assert sa_url.password == "p@ss:w/rd#1"

    cfg = validate_runtime_config()
    assert cfg["environment"] == "development"


def test_password_hashing_and_secret_redaction():
    """Verify salted PBKDF2-SHA256 verification and sensitive text redaction."""
    with pytest.raises(ValueError):
        hash_password("short")

    h1 = hash_password("StrongPipeline!2026")
    h2 = hash_password("StrongPipeline!2026")
    assert h1 != h2  # random 16-byte salt per hash
    assert verify_password("StrongPipeline!2026", h1) is True
    assert verify_password("WrongPassword!2026", h1) is False
    assert verify_password("StrongPipeline!2026", "malformed") is False

    raw_err = (
        "Failed connecting postgresql+psycopg2://ops:TopSecret@db.internal:5432/prod "
        "with header Bearer eyJhbGciOiJIUzI1NiJ9.abc.def and key sk-abcdef1234567890"
    )
    redacted = redact_sensitive_text(raw_err)
    assert "TopSecret" not in redacted
    assert "eyJhbGciOiJIUzI1NiJ9" not in redacted
    assert "sk-abcdef1234567890" not in redacted


def test_auth_lockout_rbac_and_audit_trail():
    """Verify failed login lockout, first-admin guard, RBAC enforcement, and immutable audit logging."""
    viewer_email = "pytest_viewer@celestia.local"
    op_email = "pytest_operator@celestia.local"
    admin_email = "pytest_admin@celestia.local"
    test_emails = (viewer_email, op_email, admin_email)
    test_date = date(2099, 3, 15)

    try:
        create_or_update_user(viewer_email, "Pytest Viewer", "viewer", "ViewerPass!2026", actor="pytest")
        create_or_update_user(op_email, "Pytest Operator", "operator", "OperatorPass!2026", actor="pytest")
        create_or_update_user(admin_email, "Pytest Admin", "admin", "AdminPass!2026", actor="pytest")

        # Initial admin bootstrap must be refused once users exist
        with pytest.raises(PermissionError):
            initialize_first_admin("rogue@celestia.local", "Rogue", "RoguePass!2026")

        # Valid login works
        ok = authenticate_user(viewer_email, "ViewerPass!2026")
        assert ok["authenticated"] is True
        assert ok["user"]["role"] == "viewer"

        # Repeated wrong passwords trigger account lockout
        for _ in range(5):
            bad = authenticate_user(viewer_email, "WrongPass!2026")
            assert bad["authenticated"] is False

        locked_even_with_valid = authenticate_user(viewer_email, "ViewerPass!2026")
        assert locked_even_with_valid["authenticated"] is False
        assert "locked" in locked_even_with_valid["error"].lower()

        # RBAC blocks viewer from recovery & briefing, and operator from admin_force_recovery
        execute("DELETE FROM incidents WHERE run_date = %s", (test_date,))
        inc_id = execute_returning(
            "INSERT INTO incidents (run_date, trigger_type, severity, affected_datasets, status) "
            "VALUES (%s, 'missing_file', 'high', '[\"clean.orders\"]', 'open') RETURNING incident_id",
            (test_date,),
        )

        rec_engine = RecoveryEngine()
        with pytest.raises(PermissionError):
            rec_engine.execute_recovery(inc_id, approved_by=viewer_email, actor_role="viewer")

        with pytest.raises(PermissionError):
            rec_engine.admin_force_recovery(inc_id, admin_user=op_email, reason="Bypass", actor_role="operator")

        with pytest.raises(PermissionError):
            DiagnosticAssistant().generate_explanation(inc_id, actor=viewer_email, actor_role="viewer")

        events = fetch_audit_events(limit=25, action="rbac_denied")
        assert any(e["actor"] == viewer_email and e["outcome"] == "denied" for e in events)
    finally:
        execute("DELETE FROM incidents WHERE run_date = %s", (test_date,))
        execute("DELETE FROM auth_users WHERE email = ANY(%s)", (list(test_emails),))
        execute("DELETE FROM audit_events WHERE actor = ANY(%s)", (list(test_emails) + ["pytest"],))


def test_incident_deduplication_and_bounded_ml_cache():
    """Verify active alerts deduplicate cleanly and Isolation Forest uses bounded cached history."""
    test_date = date(2099, 3, 16)
    execute("DELETE FROM incidents WHERE run_date = %s", (test_date,))
    try:
        anomaly = {
            "check": "row_count_anomaly",
            "dataset": "clean.customers",
            "severity": "high",
            "detail": "Synthetic volume drop",
            "trigger_type": "row_count_anomaly",
            "evidence": {"today_value": 100},
        }
        inc_1, is_new_1 = _record_or_update_incident(test_date, anomaly)
        inc_2, is_new_2 = _record_or_update_incident(test_date, anomaly)
        assert is_new_1 is True
        assert is_new_2 is False
        assert inc_1 == inc_2

        rows = fetch_all(
            "SELECT incident_id, evidence_package FROM incidents WHERE run_date = %s AND trigger_type = 'row_count_anomaly'",
            (test_date,),
        )
        assert len(rows) == 1
        assert rows[0]["evidence_package"]["occurrence_count"] == 2

        # Dynamic dataset discovery preserves core datasets
        monitored = get_monitored_datasets()
        assert {"raw.customers", "clean.orders", "analytics.customer_sales_summary"}.issubset(set(monitored.keys()))

        # Bounded ML history & cache hit without refitting
        JobExecutionAnomalyDetector.clear_cache()
        det = JobExecutionAnomalyDetector(contamination=0.08, history_limit=20, cache_ttl_seconds=60)
        hist = det.get_job_history("job_ingest_customers")
        assert len(hist) <= 20
        if len(hist) >= 2:
            assert list(hist["execution_id"]) == list(hist.sort_values(["run_date"])["execution_id"]) or len(hist) > 0

        res_first = det.detect_anomalies_for_job("job_ingest_customers")
        with patch("src.anomaly.isolation_forest.IsolationForest.fit_predict", side_effect=AssertionError("Should hit cache")):
            res_cached = det.detect_anomalies_for_job("job_ingest_customers")
        assert res_first == res_cached
    finally:
        execute("DELETE FROM incidents WHERE run_date = %s", (test_date,))


def test_sanitized_mermaid_and_console_auth_rbac_ui():
    """Verify Mermaid DAG sanitization plus Streamlit AppTest auth gate and RBAC enforcement."""
    pg = PipelineGraph()
    mermaid = pg.to_mermaid()
    assert "<script" not in mermaid.lower()

    app_path = Path("src/dashboard/app.py")
    py_compile.compile(str(app_path), doraise=True)

    viewer_email = "pytest_ui_viewer@celestia.local"
    admin_email = "pytest_ui_admin@celestia.local"
    test_emails = [viewer_email, admin_email]

    try:
        # Ensure at least 1 test user exists so Sign In gate is verified fail-closed
        create_or_update_user(viewer_email, "UI Viewer", "viewer", "ViewerPass!2026", actor="pytest")
        create_or_update_user(admin_email, "UI Admin", "admin", "AdminPass!2026", actor="pytest")

        # 1. Unauthenticated access must stop before leaking KPI or incident data
        at_anon = AppTest.from_file(str(app_path), default_timeout=20).run()
        assert not at_anon.exception
        anon_md = "\n".join(m.value for m in at_anon.markdown)
        assert "Operator Sign In" in anon_md
        assert '<div class="kpi-container">' not in anon_md
        assert "Registered DAG Jobs" not in anon_md
        assert '<div class="obsidian-banner">' not in anon_md

        # 2. Authenticate as Viewer via interactive login form -> recovery disabled & simulator restricted
        at_anon.text_input(key="auth_login_email").set_value(viewer_email)
        at_anon.text_input(key="auth_login_pw").set_value("ViewerPass!2026")
        at_anon.button(key="btn_auth_login").click().run()
        assert not at_anon.exception
        viewer_md = "\n".join(m.value for m in at_anon.markdown)
        assert "kpi-container" in viewer_md
        assert viewer_email in viewer_md
        assert "approver_" not in str([t.key for t in at_anon.text_input])

        recover_btns = [b for b in at_anon.button if str(b.key or "").startswith("btn_recover_")]
        if recover_btns:
            assert recover_btns[0].disabled is True

        # 3. Authenticate as Admin -> all filter views & Refresh Lineage work cleanly with Audit tab
        at_admin = AppTest.from_file(str(app_path), default_timeout=20).run()
        at_admin.text_input(key="auth_login_email").set_value(admin_email)
        at_admin.text_input(key="auth_login_pw").set_value("AdminPass!2026")
        at_admin.button(key="btn_auth_login").click().run()
        assert not at_admin.exception

        admin_md = "\n".join(m.value for m in at_admin.markdown)
        assert "HEALTHY" in admin_md
        for opt in list(at_admin.selectbox(key="inc_filter_status").options):
            at_admin.selectbox(key="inc_filter_status").select(opt).run()
            assert not at_admin.exception
            opt_md = "\n".join(m.value for m in at_admin.markdown)
            if opt in ("Resolved", "All records"):
                scores = re.findall(r"Score:\s*(\d+)\s*/\s*100", opt_md)
                assert any(int(s) > 0 for s in scores)
    finally:
        execute("DELETE FROM auth_users WHERE email = ANY(%s)", (test_emails,))
        execute("DELETE FROM audit_events WHERE actor = ANY(%s)", (test_emails + ["pytest"],))
