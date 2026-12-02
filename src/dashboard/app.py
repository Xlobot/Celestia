"""
Pipeline Root Cause Analysis & Recovery Assistant
==================================================
Operational Engineering Console
Run with:
    streamlit run src/dashboard/app.py
"""

import os
import sys
import json
import html
import streamlit as st
import streamlit.components.v1 as components
import pandas as pd
from datetime import date, datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.api.client import APIError, CelestiaAPIClient
from src.security.sanitizer import redact_sensitive_text

API_URL = os.environ.get("CELESTIA_API_URL", "").strip().rstrip("/")
RUNTIME_ENV = os.environ.get("ENVIRONMENT", "development").strip().lower() or "development"

_DIRECT_VIEWER_PERMS = frozenset({"read_incidents", "read_dag", "read_logs", "read_audit"})
_DIRECT_OPERATOR_PERMS = _DIRECT_VIEWER_PERMS | frozenset({"generate_briefing", "execute_recovery"})
_DIRECT_ADMIN_PERMS = _DIRECT_OPERATOR_PERMS | frozenset({"admin_override", "run_simulator", "manage_users"})
_ROLE_PERMS_MAP = {
    "viewer": _DIRECT_VIEWER_PERMS,
    "operator": _DIRECT_OPERATOR_PERMS,
    "admin": _DIRECT_ADMIN_PERMS,
}


def has_permission(role: str, permission: str) -> bool:
    return permission in _ROLE_PERMS_MAP.get(role or "", frozenset())


# ─────────────────────────────────────────────────────────────
# LAZY-LOADED LOCAL COMPONENT FACTORIES (ONLY USED WHEN DIRECT)
# ─────────────────────────────────────────────────────────────
_GRAPH_INSTANCE = None
_ASSISTANT_INSTANCE = None
_RECOVERY_INSTANCE = None


def _api_client() -> CelestiaAPIClient:
    return CelestiaAPIClient(API_URL, token=st.session_state.get("auth_token"))


def get_graph():
    global _GRAPH_INSTANCE
    if _GRAPH_INSTANCE is None:
        from src.graph.pipeline_graph import PipelineGraph
        _GRAPH_INSTANCE = PipelineGraph()
    return _GRAPH_INSTANCE


def reload_graph():
    global _GRAPH_INSTANCE
    from src.graph.pipeline_graph import PipelineGraph
    _GRAPH_INSTANCE = PipelineGraph()
    return _GRAPH_INSTANCE


def get_assistant():
    global _ASSISTANT_INSTANCE
    if _ASSISTANT_INSTANCE is None:
        from src.llm.assistant import DiagnosticAssistant
        _ASSISTANT_INSTANCE = DiagnosticAssistant()
    return _ASSISTANT_INSTANCE


def get_recovery():
    global _RECOVERY_INSTANCE
    if _RECOVERY_INSTANCE is None:
        from src.recovery.recovery_engine import RecoveryEngine
        _RECOVERY_INSTANCE = RecoveryEngine()
    return _RECOVERY_INSTANCE


# ─────────────────────────────────────────────────────────────
# PAGE CONFIGURATION & WARM EDITORIAL + OBSIDIAN DESIGN SYSTEM
# ─────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Celestia — Pipeline Reliability & RCA Console",
    layout="wide",
    initial_sidebar_state="collapsed"
)

st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500&family=Instrument+Serif:ital@0;1&family=JetBrains+Mono:wght@400;500&display=swap');

    :root {
        --bg-page: #f6f3ec;
        --bg-card: #fdfbf7;
        --bg-raised: #ece7dc;
        --bg-obsidian: #141519;
        --bg-obsidian-card: #1b1d24;
        --bg-obsidian-raised: #242731;
        --ink-primary: #181512;
        --ink-secondary: #544d44;
        --ink-muted: #787065;
        --console-primary: #f1efe9;
        --console-secondary: #a6a198;
        --console-muted: #78736b;
        --hairline: rgba(24, 21, 18, 0.12);
        --hairline-strong: rgba(24, 21, 18, 0.22);
        --console-hairline: rgba(241, 239, 233, 0.1);
        --accent: #d9480f;
        --accent-hover: #c23e0b;
        --positive: #15803d;
        --positive-light: #4ade80;
        --negative: #dc2626;
        --negative-light: #f87171;
        --ease: cubic-bezier(0.22, 1, 0.36, 1);
    }

    @keyframes enterUp {
        from { opacity: 0; transform: translateY(10px); }
        to   { opacity: 1; transform: translateY(0); }
    }

    @keyframes barGrow {
        from { transform: scaleX(0); }
        to   { transform: scaleX(1); }
    }

    /* Warm Architectural Paper Canvas + Subtle Blueprint Grid */
    .stApp, [data-testid="stAppViewContainer"] {
        background-color: #f6f3ec;
        color: #181512;
        font-family: "IBM Plex Sans", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
        background-image:
            linear-gradient(to right, rgba(24, 21, 18, 0.035) 1px, transparent 1px),
            linear-gradient(to bottom, rgba(24, 21, 18, 0.035) 1px, transparent 1px);
        background-size: 48px 48px;
    }

    [data-testid="stHeader"] {
        background-color: rgba(246, 243, 236, 0.85);
        backdrop-filter: blur(8px);
        border-bottom: 1px solid rgba(24, 21, 18, 0.08);
    }

    .block-container {
        max-width: 1280px;
        padding-top: 2rem;
        padding-bottom: 3rem;
    }

    /* Typography overrides for Streamlit markdown elements */
    [data-testid="stMarkdownContainer"],
    [data-testid="stMarkdownContainer"] p,
    [data-testid="stMarkdownContainer"] li,
    label, .stCaption {
        color: #181512;
        font-family: "IBM Plex Sans", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    }

    [data-testid="stMarkdownContainer"] h2,
    [data-testid="stMarkdownContainer"] h3,
    [data-testid="stMarkdownContainer"] h4 {
        font-family: "Instrument Serif", Georgia, serif;
        font-weight: 400;
        letter-spacing: -0.02em;
        color: #181512;
    }

    /* Native Tabs styled cleanly on Warm Paper with Signal Ember active indicator */
    .stTabs [data-baseweb="tab-list"] {
        gap: 8px;
        border-bottom: 1px solid var(--hairline-strong);
        background-color: transparent;
        margin-bottom: 20px;
    }

    .stTabs [data-baseweb="tab"] {
        height: 40px;
        padding: 0 16px;
        background-color: transparent;
        color: var(--ink-muted);
        font-family: "IBM Plex Sans", sans-serif;
        font-size: 14px;
        font-weight: 500;
        border-radius: 6px 6px 0 0;
        transition: color 150ms var(--ease), background-color 150ms var(--ease);
    }

    .stTabs [data-baseweb="tab"]:hover {
        color: var(--ink-primary);
        background-color: rgba(24, 21, 18, 0.04);
    }

    .stTabs [aria-selected="true"] {
        color: var(--ink-primary) !important;
        background-color: var(--bg-card) !important;
        border: 1px solid var(--hairline);
        border-bottom-color: var(--bg-card);
    }

    .stTabs [data-baseweb="tab-highlight"] {
        background-color: var(--accent) !important;
        height: 2px !important;
    }

    /* Inputs, Selectboxes & Popovers (force crisp light card surfaces) */
    [data-baseweb="select"] > div,
    [data-baseweb="input"] > div,
    [data-testid="stDateInput"] > div > div {
        background-color: var(--bg-card) !important;
        border: 1px solid var(--hairline-strong) !important;
        border-radius: 8px !important;
        color: var(--ink-primary) !important;
    }

    [data-baseweb="select"] span,
    [data-baseweb="input"] input,
    [data-testid="stDateInput"] input,
    [data-testid="stSelectbox"] svg {
        color: var(--ink-primary) !important;
        fill: var(--ink-primary) !important;
    }

    [data-baseweb="popover"],
    [data-baseweb="popover"] > div,
    [data-baseweb="menu"],
    ul[role="listbox"] {
        background-color: var(--bg-card) !important;
        border: 1px solid var(--hairline-strong) !important;
        color: var(--ink-primary) !important;
    }

    ul[role="listbox"] li,
    [role="option"] {
        background-color: var(--bg-card) !important;
        color: var(--ink-primary) !important;
    }

    ul[role="listbox"] li:hover,
    [role="option"]:hover,
    [role="option"][aria-selected="true"] {
        background-color: var(--bg-raised) !important;
    }

    [data-testid="stCheckbox"] label span {
        color: var(--ink-primary) !important;
    }

    [data-testid="stExpander"] details {
        background-color: var(--bg-card) !important;
        border: 1px solid var(--hairline-strong) !important;
        border-radius: 8px !important;
        color: var(--ink-primary) !important;
    }

    [data-testid="stExpander"] summary,
    [data-testid="stExpander"] summary span,
    [data-testid="stExpander"] svg {
        color: var(--ink-primary) !important;
        fill: var(--ink-primary) !important;
    }

    [data-testid="stTextInput"] button,
    [data-baseweb="input"] button {
        background-color: transparent !important;
        color: var(--ink-secondary) !important;
        border: none !important;
        box-shadow: none !important;
    }

    [data-testid="stTextInput"] button svg,
    [data-baseweb="input"] button svg {
        color: var(--ink-secondary) !important;
        fill: var(--ink-secondary) !important;
    }

    /* Buttons */
    .stButton > button {
        border-radius: 8px !important;
        font-family: "IBM Plex Sans", sans-serif !important;
        font-size: 14px !important;
        font-weight: 500 !important;
        border: 1px solid var(--hairline-strong) !important;
        background-color: var(--bg-card) !important;
        color: var(--ink-primary) !important;
        transition: background-color 150ms var(--ease), transform 130ms var(--ease), border-color 150ms var(--ease) !important;
    }

    .stButton > button:hover {
        background-color: var(--bg-raised) !important;
        border-color: var(--ink-primary) !important;
    }

    .stButton > button:active {
        transform: scale(0.98) !important;
    }

    .stButton > button[kind="primary"] {
        background-color: var(--accent) !important;
        border-color: var(--accent) !important;
        color: #ffffff !important;
    }

    .stButton > button[kind="primary"]:hover {
        background-color: var(--accent-hover) !important;
        border-color: var(--accent-hover) !important;
    }

    .stButton > button:disabled {
        opacity: 0.45 !important;
        cursor: not-allowed !important;
    }

    /* Header Bar */
    .app-header {
        display: flex;
        flex-wrap: wrap;
        align-items: flex-end;
        justify-content: space-between;
        gap: 16px;
        padding-bottom: 16px;
        border-bottom: 1px solid var(--hairline-strong);
        margin-bottom: 24px;
        animation: enterUp 420ms var(--ease) both;
    }

    [data-testid="stMarkdownContainer"] h1.app-title,
    .stApp h1.app-title,
    .app-title {
        font-family: "Instrument Serif", Georgia, serif !important;
        font-size: 42px !important;
        line-height: 1.02 !important;
        font-weight: 400 !important;
        letter-spacing: -0.02em !important;
        color: var(--ink-primary) !important;
        margin: 0 0 6px 0 !important;
    }

    .title-accent {
        color: var(--accent);
    }

    .app-sub {
        font-size: 14px;
        color: var(--ink-secondary);
        margin: 0;
    }

    .header-meta-group {
        display: flex;
        align-items: center;
        gap: 16px;
    }

    .sig-meta {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        font-family: "JetBrains Mono", monospace;
        font-size: 12px;
        color: var(--ink-muted);
    }

    .overview-link {
        font-family: "JetBrains Mono", monospace;
        font-size: 12px;
        padding: 6px 12px;
        border-radius: 6px;
        background-color: var(--bg-card);
        border: 1px solid var(--hairline-strong);
        color: var(--ink-primary) !important;
        text-decoration: none !important;
        transition: background-color 140ms var(--ease);
    }

    .overview-link:hover {
        background-color: var(--bg-raised);
    }

    /* 4-Cell Joined Metric Strip (identical to Landing Page metrics-bar) */
    .kpi-container {
        display: grid;
        grid-template-columns: repeat(4, 1fr);
        background-color: var(--bg-card);
        border: 1px solid var(--hairline-strong);
        border-radius: 12px;
        margin-bottom: 24px;
        box-shadow: 0 2px 10px rgba(24, 21, 18, 0.04);
        animation: enterUp 480ms var(--ease) 60ms both;
    }

    .kpi-card {
        padding: 18px 22px;
        border-right: 1px solid var(--hairline);
    }

    .kpi-card:last-child {
        border-right: none;
    }

    .kpi-label {
        font-size: 13px;
        color: var(--ink-secondary);
        margin-bottom: 6px;
    }

    .kpi-value {
        font-family: "JetBrains Mono", monospace;
        font-size: 28px;
        line-height: 1.05;
        font-weight: 500;
        color: var(--ink-primary);
        font-variant-numeric: tabular-nums;
        margin-bottom: 4px;
    }

    .kpi-meta {
        font-family: "JetBrains Mono", monospace;
        font-size: 12px;
        color: var(--ink-muted);
    }

    /* Deep Obsidian Forensic Cards (matches #workbench console in Landing) */
    .obsidian-banner {
        display: flex;
        flex-wrap: wrap;
        gap: 28px;
        align-items: center;
        background-color: var(--bg-obsidian);
        color: var(--console-primary);
        border: 1px solid rgba(24, 21, 18, 0.25);
        border-radius: 12px;
        padding: 16px 22px;
        margin: 12px 0 22px 0;
        box-shadow: 0 8px 24px rgba(24, 21, 18, 0.1);
        animation: enterUp 360ms var(--ease) both;
    }

    .obsidian-card {
        background-color: var(--bg-obsidian);
        color: var(--console-primary);
        border: 1px solid rgba(24, 21, 18, 0.25);
        border-radius: 10px;
        padding: 18px 20px;
        margin-bottom: 14px;
        box-shadow: 0 6px 20px rgba(24, 21, 18, 0.08);
        animation: enterUp 380ms var(--ease) both;
    }

    .obsidian-subcard {
        background-color: var(--bg-obsidian-card);
        border: 1px solid var(--console-hairline);
        border-radius: 8px;
        padding: 14px 16px;
        margin-bottom: 12px;
        animation: enterUp 420ms var(--ease) both;
    }

    .obs-label {
        font-size: 12px;
        color: var(--console-muted);
    }

    .obs-mono {
        font-family: "JetBrains Mono", monospace;
        font-size: 13px;
        color: var(--console-primary);
        font-variant-numeric: tabular-nums;
    }

    .obs-score {
        font-family: "JetBrains Mono", monospace;
        font-size: 16px;
        font-weight: 500;
        color: #f97316;
        font-variant-numeric: tabular-nums;
    }

    .score-track {
        height: 5px;
        width: 100%;
        border-radius: 4px;
        background-color: var(--bg-obsidian-raised);
        overflow: hidden;
        margin: 8px 0 10px 0;
    }

    .score-fill {
        height: 100%;
        background-color: var(--accent);
        transform-origin: left center;
        animation: barGrow 520ms var(--ease) both;
    }

    /* Status Dots & Pills */
    .status-dot {
        width: 7px;
        height: 7px;
        border-radius: 50%;
        display: inline-block;
        flex-shrink: 0;
    }
    .dot-green { background-color: #15803d; }

    .pill {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        padding: 2px 8px;
        border-radius: 4px;
        font-family: "JetBrains Mono", monospace;
        font-size: 12px;
        font-weight: 500;
        line-height: 1.4;
    }
    .pill-critical {
        background-color: rgba(220, 38, 38, 0.16);
        color: #fca5a5;
        border: 1px solid rgba(220, 38, 38, 0.35);
    }
    .pill-high {
        background-color: rgba(217, 72, 15, 0.18);
        color: #fdba74;
        border: 1px solid rgba(217, 72, 15, 0.38);
    }
    .pill-medium {
        background-color: rgba(234, 179, 8, 0.14);
        color: #fde047;
        border: 1px solid rgba(234, 179, 8, 0.3);
    }
    .pill-resolved {
        background-color: rgba(74, 222, 128, 0.14);
        color: #86efac;
        border: 1px solid rgba(74, 222, 128, 0.32);
    }
    .pill-neutral {
        background-color: rgba(166, 161, 152, 0.14);
        color: #d6d3cd;
        border: 1px solid rgba(166, 161, 152, 0.25);
    }

    .mono {
        font-family: "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
        font-size: 13px;
    }

    @media (max-width: 900px) {
        .kpi-container {
            grid-template-columns: repeat(2, 1fr);
        }
        .kpi-card:nth-child(2n) {
            border-right: none;
        }
        .kpi-card:nth-child(-n+2) {
            border-bottom: 1px solid var(--hairline);
        }
    }

    @media (prefers-reduced-motion: reduce) {
        * {
            animation-duration: 0.01ms !important;
            transition-duration: 0.01ms !important;
        }
    }
</style>
""", unsafe_allow_html=True)


def load_kpis():
    if API_URL:
        data = _api_client().get_kpis()
        return (
            data["jobs_total"],
            data["jobs_active"],
            data["incidents_total"],
            data["incidents_open"],
            data["incidents_resolved"],
        )
    from db.connection import fetch_all
    jobs_count = fetch_all("SELECT COUNT(*) as c FROM pipeline_jobs")[0]["c"]
    jobs_active = fetch_all("SELECT COUNT(*) as c FROM pipeline_jobs WHERE is_active = TRUE")[0]["c"]
    incidents_total = fetch_all("SELECT COUNT(*) as c FROM incidents")[0]["c"]
    incidents_open = fetch_all("SELECT COUNT(*) as c FROM incidents WHERE status IN ('open', 'investigating')")[0]["c"]
    incidents_resolved = fetch_all("SELECT COUNT(*) as c FROM incidents WHERE status = 'resolved'")[0]["c"]
    return jobs_count, jobs_active, incidents_total, incidents_open, incidents_resolved


def _get_authenticated_user() -> dict | None:
    """Validate current Streamlit session user and enforce server-side TTL expiry."""
    user = st.session_state.get("auth_user")
    exp_str = st.session_state.get("auth_expires_at")
    if not user or not exp_str:
        return None
    if API_URL and not st.session_state.get("auth_token"):
        st.session_state.pop("auth_user", None)
        return None
    try:
        expires_at = datetime.fromisoformat(exp_str)
        if datetime.now(timezone.utc) >= expires_at:
            if not API_URL:
                from src.security.audit import record_audit_event
                record_audit_event(
                    actor=user.get("email", "unknown"),
                    actor_role=user.get("role", "unknown"),
                    action="auth_session_expired",
                    resource_type="session",
                    resource_id=user.get("email"),
                    outcome="success",
                )
            st.session_state.pop("auth_user", None)
            st.session_state.pop("auth_expires_at", None)
            st.session_state.pop("auth_token", None)
            return None
    except Exception:
        st.session_state.pop("auth_user", None)
        st.session_state.pop("auth_expires_at", None)
        st.session_state.pop("auth_token", None)
        return None
    return user


def _render_auth_gate() -> dict:
    """Block console access until an operator authenticates (or initializes the first admin)."""
    user = _get_authenticated_user()
    if user:
        return user

    st.markdown("""
    <div class="app-header">
        <div>
            <h1 class="app-title">Pipeline Reliability &amp; Root Cause <span class="title-accent">Console</span></h1>
            <p class="app-sub">Authenticated control plane for pipeline diagnostics and controlled recovery</p>
        </div>
        <div class="header-meta-group">
            <span class="sig-meta"><span class="status-dot dot-green"></span> Auth Required</span>
            <a href="http://localhost:8080" target="_blank" rel="noopener noreferrer" class="overview-link">Overview</a>
        </div>
    </div>
    """, unsafe_allow_html=True)

    _, center_col, _ = st.columns([1, 1.4, 1])
    with center_col:
        if API_URL:
            is_initialized = _api_client().auth_status().get("initialized", True)
        else:
            from src.security.auth import count_users
            is_initialized = count_users() > 0

        if not is_initialized:
            st.markdown("""
            <div class="obsidian-card">
                <div class="obs-label">Initial Setup</div>
                <div class="obs-mono" style="font-size: 16px; margin-top: 4px; margin-bottom: 6px;">
                    Create First Administrator Account
                </div>
                <div style="font-size: 13px; color: #a6a198; line-height: 1.5;">
                    No operator accounts exist yet. Initialize the primary administrator account to unlock the console.
                    This bootstrap setup disables permanently after the first user is created.
                </div>
            </div>
            """, unsafe_allow_html=True)
            setup_email = st.text_input("Administrator email", placeholder="admin@company.com", key="auth_init_email")
            setup_name = st.text_input("Display name", placeholder="Platform Admin", key="auth_init_name")
            setup_pw = st.text_input("Password (minimum 10 characters)", type="password", key="auth_init_pw")
            setup_pw2 = st.text_input("Confirm password", type="password", key="auth_init_pw2")
            if st.button("Initialize Admin Account", type="primary", key="btn_auth_init", use_container_width=True):
                if setup_pw != setup_pw2:
                    st.error("Passwords do not match.")
                else:
                    try:
                        if API_URL:
                            res = _api_client().initialize_admin(setup_email, setup_name, setup_pw)
                            st.session_state["auth_token"] = res["access_token"]
                            st.session_state["auth_user"] = res["user"]
                            st.session_state["auth_expires_at"] = res["expires_at"]
                            st.rerun()
                        else:
                            from src.security.auth import authenticate_user, initialize_first_admin
                            initialize_first_admin(setup_email, setup_name, setup_pw)
                            res = authenticate_user(setup_email, setup_pw)
                            if res.get("authenticated"):
                                st.session_state["auth_user"] = res["user"]
                                st.session_state["auth_expires_at"] = res["expires_at"]
                                st.rerun()
                    except Exception as exc:
                        st.error(str(exc))
        else:
            st.markdown("""
            <div class="obsidian-card">
                <div class="obs-label">Security Gate</div>
                <div class="obs-mono" style="font-size: 16px; margin-top: 4px; margin-bottom: 6px;">
                    Operator Sign In
                </div>
                <div style="font-size: 13px; color: #a6a198; line-height: 1.5;">
                    Sign in with your provisioned Celestia credentials. Sessions enforce RBAC roles,
                    account lockout protection, and immutable audit logging.
                </div>
            </div>
            """, unsafe_allow_html=True)
            login_email = st.text_input("Operator email", key="auth_login_email")
            login_pw = st.text_input("Password", type="password", key="auth_login_pw")
            if st.button("Sign In", type="primary", key="btn_auth_login", use_container_width=True):
                if API_URL:
                    try:
                        res = _api_client().login(login_email, login_pw)
                        st.session_state["auth_token"] = res["access_token"]
                        st.session_state["auth_user"] = res["user"]
                        st.session_state["auth_expires_at"] = res["expires_at"]
                        st.rerun()
                    except APIError as exc:
                        st.error(str(exc.detail))
                else:
                    from src.security.auth import authenticate_user
                    res = authenticate_user(login_email, login_pw)
                    if res.get("authenticated"):
                        st.session_state["auth_user"] = res["user"]
                        st.session_state["auth_expires_at"] = res["expires_at"]
                        st.rerun()
                    else:
                        st.error(res.get("error", "Authentication failed."))
    st.stop()


# ─────────────────────────────────────────────────────────────
# AUTHENTICATED HEADER & KPI STRIP
# ─────────────────────────────────────────────────────────────
current_user = _render_auth_gate()
current_email = current_user["email"]
current_role = current_user["role"]

try:
    jobs_count, jobs_active, inc_total, inc_open, inc_resolved = load_kpis()
except APIError as exc:
    if exc.status_code == 401:
        st.session_state.pop("auth_token", None)
        st.session_state.pop("auth_user", None)
        st.session_state.pop("auth_expires_at", None)
        st.rerun()
    raise

mode_label = "API" if API_URL else "DIRECT"

hdr_left, hdr_right = st.columns([5, 1])
with hdr_left:
    st.markdown(f"""
    <div class="app-header" style="border-bottom: none; margin-bottom: 0; padding-bottom: 6px;">
        <div>
            <h1 class="app-title">Pipeline Reliability &amp; Root Cause <span class="title-accent">Console</span></h1>
            <p class="app-sub">Lineage ancestry tracing, Tukey IQR validation, and controlled cascading recovery</p>
        </div>
        <div class="header-meta-group">
            <span class="sig-meta"><span class="status-dot dot-green"></span> {html.escape(current_email)} · {html.escape(current_role.upper())} · {html.escape(RUNTIME_ENV.upper())} · {mode_label}</span>
            <a href="http://localhost:8080" target="_blank" rel="noopener noreferrer" class="overview-link">Overview</a>
        </div>
    </div>
    """, unsafe_allow_html=True)
with hdr_right:
    st.markdown("<div style='height: 18px;'></div>", unsafe_allow_html=True)
    if st.button("Sign Out", key="btn_auth_logout", use_container_width=True):
        if not API_URL:
            from src.security.audit import record_audit_event
            record_audit_event(
                actor=current_email,
                actor_role=current_role,
                action="auth_logout",
                resource_type="session",
                resource_id=current_email,
                outcome="success",
            )
        st.session_state.pop("auth_token", None)
        st.session_state.pop("auth_user", None)
        st.session_state.pop("auth_expires_at", None)
        st.rerun()

st.markdown("<div style='border-bottom: 1px solid rgba(24, 21, 18, 0.22); margin: 4px 0 22px 0;'></div>", unsafe_allow_html=True)

open_color = "#d9480f" if inc_open > 0 else "#15803d"
st.markdown(f"""
<div class="kpi-container">
    <div class="kpi-card">
        <div class="kpi-label">Registered DAG Jobs</div>
        <div class="kpi-value">{jobs_count}</div>
        <div class="kpi-meta">{jobs_active} active pipeline task(s)</div>
    </div>
    <div class="kpi-card">
        <div class="kpi-label">Total Recorded Incidents</div>
        <div class="kpi-value">{inc_total}</div>
        <div class="kpi-meta">PostgreSQL audit ledger</div>
    </div>
    <div class="kpi-card">
        <div class="kpi-label">Active / In Triage</div>
        <div class="kpi-value" style="color: {open_color};">{inc_open}</div>
        <div class="kpi-meta">{'Requires investigation' if inc_open > 0 else 'All pipelines nominal'}</div>
    </div>
    <div class="kpi-card">
        <div class="kpi-label">Resolved Incidents</div>
        <div class="kpi-value" style="color: #15803d;">{inc_resolved}</div>
        <div class="kpi-meta">Verified post-recovery</div>
    </div>
</div>
""", unsafe_allow_html=True)


# ─────────────────────────────────────────────────────────────
# CLEAN TAB NAVIGATION
# ─────────────────────────────────────────────────────────────
tab_incidents, tab_graph, tab_runs, tab_audit, tab_simulator = st.tabs([
    "Incidents & Remediation",
    "Lineage DAG",
    "Execution Logs",
    "Audit & Health",
    "Fault Simulator",
])


# ═════════════════════════════════════════════════════════════
# TAB 1: INCIDENT TRIAGE & RECOVERY
# ═════════════════════════════════════════════════════════════
with tab_incidents:
    st.markdown("### Incident Triage Console")

    filter_status = st.selectbox(
        "Filter by status",
        options=["Active (open / investigating)", "Resolved", "All records"],
        index=0,
        label_visibility="collapsed",
        key="inc_filter_status",
    )

    if API_URL:
        filter_key = (
            "active"
            if filter_status == "Active (open / investigating)"
            else "resolved"
            if filter_status == "Resolved"
            else "all"
        )
        incidents = _api_client().list_incidents(status_filter=filter_key, limit=100)
    else:
        from db.connection import fetch_all
        query = """
            SELECT incident_id, run_date, trigger_type, severity, status,
                   affected_datasets, ranked_causes, llm_explanation, llm_recommendation,
                   resolved_by, resolution_notes, detected_at
            FROM incidents
        """
        if filter_status == "Active (open / investigating)":
            query += " WHERE status IN ('open', 'investigating')"
        elif filter_status == "Resolved":
            query += " WHERE status = 'resolved'"

        query += " ORDER BY incident_id DESC"
        incidents = fetch_all(query)

    if not incidents:
        st.markdown("""
        <div class="obsidian-card" style="text-align: center; color: #a6a198;">
            No incidents match this filter. All monitored datasets are operating within expected baselines.
        </div>
        """, unsafe_allow_html=True)
    else:
        incident_options = {}
        for r in incidents:
            label = f"Incident #{r['incident_id']} · {r['run_date']} · {r['trigger_type'].replace('_', ' ')} ({r['status'].capitalize()})"
            incident_options[label] = r["incident_id"]

        selected_label = st.selectbox(
            "Select incident to investigate",
            options=list(incident_options.keys()),
            key="inc_select_label",
        )
        selected_id = incident_options[selected_label]
        sel_inc = next(r for r in incidents if r["incident_id"] == selected_id)

        status_pill_class = "pill-resolved" if sel_inc["status"] == "resolved" else "pill-critical"
        sev_pill_class = f"pill-{sel_inc['severity'].lower()}" if sel_inc['severity'].lower() in ['critical', 'high', 'medium'] else "pill-neutral"

        aff_ds = sel_inc.get("affected_datasets")
        if isinstance(aff_ds, str):
            try:
                aff_ds = json.loads(aff_ds)
            except Exception:
                aff_ds = [aff_ds]
        aff_str = html.escape(", ".join(aff_ds) if isinstance(aff_ds, list) else str(aff_ds))

        st.markdown(f"""
        <div class="obsidian-banner">
            <div><span class="obs-label">Incident ID</span><br><span class="obs-mono">#{sel_inc['incident_id']}</span></div>
            <div><span class="obs-label">Run Date</span><br><span class="obs-mono">{sel_inc['run_date']}</span></div>
            <div><span class="obs-label">Trigger</span><br><span class="obs-mono">{html.escape(str(sel_inc['trigger_type']))}</span></div>
            <div><span class="obs-label">Affected Datasets</span><br><span class="obs-mono">{aff_str}</span></div>
            <div><span class="obs-label">Severity</span><br><span class="pill {sev_pill_class}">{sel_inc['severity'].capitalize()}</span></div>
            <div><span class="obs-label">Status</span><br><span class="pill {status_pill_class}">{sel_inc['status'].capitalize()}</span></div>
        </div>
        """, unsafe_allow_html=True)

        col_left, col_right = st.columns([3, 2], gap="large")

        # ── Left Column: Forensic Diagnostics ─────────────
        with col_left:
            st.markdown("#### Diagnostic Investigation")

            ranked = sel_inc.get("ranked_causes")
            if isinstance(ranked, str):
                try:
                    ranked = json.loads(ranked)
                except Exception:
                    ranked = []

            if ranked and isinstance(ranked, list):
                st.markdown("**Identified Root Causes (Lineage & Evidence Scoring):**")
                for idx, cause in enumerate(ranked, start=1):
                    job_name = html.escape(str(cause.get("job_id", "unknown")))
                    score = int(cause.get("evidence_score", cause.get("score", 0)) or 0)
                    pct = max(0, min(100, score))
                    evidence = cause.get("evidence", [])
                    downstream = cause.get("impacted_downstream", [])
                    downstream_str = html.escape(", ".join(downstream) if downstream else "None")
                    evidence_str = html.escape("; ".join(evidence) if evidence else "Ranked by dependency ancestry")

                    st.markdown(f"""
                    <div class="obsidian-card" style="padding: 16px 18px;">
                        <div style="display: flex; justify-content: space-between; align-items: baseline;">
                            <span class="obs-mono" style="font-weight: 500; font-size: 14px;">#{idx} {job_name}</span>
                            <span class="obs-score">Score: {score} / 100</span>
                        </div>
                        <div class="score-track">
                            <div class="score-fill" style="width: {pct}%;"></div>
                        </div>
                        <div style="font-size: 13px; color: #a6a198; margin-bottom: 6px;">
                            <strong style="color: #f1efe9; font-weight: 500;">Downstream blast radius:</strong>
                            <span class="obs-mono">{downstream_str}</span>
                        </div>
                        <div style="font-size: 12px; color: #78736b; line-height: 1.5;">
                            {evidence_str}
                        </div>
                    </div>
                    """, unsafe_allow_html=True)
            else:
                st.caption("No ranked causes recorded yet for this incident.")

            explanation = sel_inc.get("llm_explanation")
            recommendation = sel_inc.get("llm_recommendation")
            can_brief = has_permission(current_role, "generate_briefing")

            if st.button(
                "Generate Diagnostic Briefing",
                disabled=not can_brief,
                key=f"btn_ai_{selected_id}",
            ):
                with st.spinner("Compiling DAG lineage, execution metadata, and telemetry facts..."):
                    if API_URL:
                        res = _api_client().generate_briefing(selected_id)
                    else:
                        asst = get_assistant()
                        res = asst.generate_explanation(
                            selected_id,
                            actor=current_email,
                            actor_role=current_role,
                        )
                    explanation = res["explanation"]
                    recommendation = res["recommendation"]
                    st.rerun()

            if not can_brief:
                st.caption("Notice: Generating briefings requires Operator or Admin role.")

            if explanation:
                st.markdown("---")
                st.markdown(redact_sensitive_text(explanation))
                if recommendation:
                    st.markdown(redact_sensitive_text(recommendation))
            else:
                st.caption("No written briefing compiled yet. Click above to synthesize evidence.")

        # ── Right Column: Controlled Remediation ──────────
        with col_right:
            st.markdown("#### Remediation & Recovery")
            if API_URL:
                plan = _api_client().get_recovery_plan(selected_id)
            else:
                recovery = get_recovery()
                plan = recovery.generate_recovery_plan(selected_id)

            action = html.escape(str(plan.get("action", "INVESTIGATE_MANUALLY")))
            target_job = html.escape(str(plan.get("target_job", "N/A")))
            exec_order = plan.get("execution_order", [])
            exec_str = html.escape(" -> ".join(exec_order) if exec_order else "None")
            is_safe = plan.get("is_safe_to_execute", False)

            st.markdown(f"""
            <div class="obsidian-card">
                <div style="border-bottom: 1px solid rgba(241,239,233,0.1); padding-bottom: 10px; margin-bottom: 12px;">
                    <span class="obs-label">Action Strategy</span><br>
                    <span class="obs-mono">{action}</span>
                </div>
                <div style="border-bottom: 1px solid rgba(241,239,233,0.1); padding-bottom: 10px; margin-bottom: 12px;">
                    <span class="obs-label">Target Task</span><br>
                    <span class="obs-mono">{target_job}</span>
                </div>
                <div style="border-bottom: 1px solid rgba(241,239,233,0.1); padding-bottom: 10px; margin-bottom: 12px;">
                    <span class="obs-label">Topological Execution Order</span><br>
                    <span class="obs-mono">{exec_str}</span>
                </div>
                <div>
                    <span class="obs-label">Precondition Assessment</span><br>
                    <div style="margin-top: 4px;">
                        <span class="pill {'pill-resolved' if is_safe else 'pill-critical'}">
                            {'Preconditions Satisfied' if is_safe else 'Execution Blocked'}
                        </span>
                    </div>
                </div>
            </div>
            """, unsafe_allow_html=True)

            if plan.get("validation_errors"):
                for err in plan["validation_errors"]:
                    st.caption(f"Blocked: {err}")

            if plan.get("validation_warnings"):
                for warn in plan["validation_warnings"]:
                    st.caption(f"Notice: {warn}")

            if sel_inc["status"] == "resolved":
                res_by = html.escape(str(sel_inc.get("resolved_by", "system")))
                res_notes = html.escape(str(sel_inc.get("resolution_notes", "Verification checks passed.")))
                st.markdown(f"""
                <div class="obsidian-subcard" style="border-color: rgba(74, 222, 128, 0.35);">
                    <div style="font-size: 13px; color: #86efac; margin-bottom: 4px;">
                        Incident marked resolved by <strong>{res_by}</strong>
                    </div>
                    <div style="font-size: 12px; color: #a6a198;">
                        {res_notes}
                    </div>
                </div>
                """, unsafe_allow_html=True)
            else:
                can_recover = has_permission(current_role, "execute_recovery")
                can_override = has_permission(current_role, "admin_override")

                st.markdown(f"""
                <div class="obsidian-subcard">
                    <div class="obs-label">Verified Approver Identity</div>
                    <div class="obs-mono" style="margin-top: 2px;">{html.escape(current_email)} ({html.escape(current_role)})</div>
                </div>
                """, unsafe_allow_html=True)

                if not can_recover:
                    st.caption("Notice: Read-only Viewer role. Operator or Admin privileges are required to trigger recovery.")

                if st.button(
                    "Execute Recovery Action",
                    type="primary",
                    disabled=(not is_safe or not can_recover),
                    key=f"btn_recover_{selected_id}",
                ):
                    with st.spinner("Dispatching recovery workflow..." if API_URL else "Executing sequential recovery re-runs and post-verification..."):
                        try:
                            if API_URL:
                                q_res = _api_client().enqueue_recovery(selected_id)
                                t = q_res.get("task") or {}
                                status_msg = "already queued/running" if q_res.get("already_active") else "queued for async worker"
                                st.success(f"Recovery task #{t.get('task_id')} {status_msg}.")
                                st.rerun()
                            else:
                                rec_res = recovery.execute_recovery(
                                    selected_id,
                                    approved_by=current_email,
                                    actor_role=current_role,
                                )
                                if rec_res.get("is_resolved"):
                                    st.success("Recovery succeeded. Downstream datasets restored and verified.")
                                    st.rerun()
                                else:
                                    st.error(f"Recovery executed but health checks detected remaining issues: {rec_res.get('notes')}")
                        except (PermissionError, APIError) as exc:
                            st.error(str(exc))

                if can_override and not is_safe:
                    with st.expander("Administrative Override (Blocked Precondition Bypass)"):
                        override_reason = st.text_input(
                            "Explicit audit justification (minimum 5 characters)",
                            key=f"override_reason_{selected_id}",
                        )
                        if st.button(
                            "Force Recovery Override",
                            disabled=len(override_reason.strip()) < 5,
                            key=f"btn_override_{selected_id}",
                        ):
                            try:
                                if API_URL:
                                    q_res = _api_client().enqueue_recovery(
                                        selected_id,
                                        force=True,
                                        reason=override_reason.strip(),
                                    )
                                    t = q_res.get("task") or {}
                                    st.success(f"Admin override task #{t.get('task_id')} queued for async worker.")
                                    st.rerun()
                                else:
                                    ov_res = recovery.admin_force_recovery(
                                        selected_id,
                                        admin_user=current_email,
                                        reason=override_reason.strip(),
                                        actor_role=current_role,
                                    )
                                    if ov_res.get("is_resolved"):
                                        st.success("Override recovery succeeded and verified.")
                                        st.rerun()
                                    else:
                                        st.error(f"Override completed with remaining anomalies: {ov_res.get('notes')}")
                            except Exception as exc:
                                st.error(str(exc))

            # Recovery task queue history for this incident
            if API_URL:
                inc_tasks = _api_client().list_tasks(incident_id=selected_id, limit=5)
            else:
                from src.worker.tasks import list_tasks
                inc_tasks = list_tasks(incident_id=selected_id, limit=5)

            if inc_tasks:
                latest_t = inc_tasks[0]
                t_status = str(latest_t.get("status", "unknown")).upper()
                st.markdown(f"""
                <div class="obsidian-subcard">
                    <div class="obs-label">Async Worker Queue (Latest Task #{latest_t.get('task_id')})</div>
                    <div class="obs-mono" style="margin-top: 2px;">Status: {html.escape(t_status)} · Worker: {html.escape(str(latest_t.get('worker_id') or 'pending'))}</div>
                </div>
                """, unsafe_allow_html=True)


# ═════════════════════════════════════════════════════════════
# TAB 2: PIPELINE LINEAGE DAG
# ═════════════════════════════════════════════════════════════
with tab_graph:
    st.markdown("### Pipeline Lineage Architecture")
    st.caption("Bipartite directed acyclic graph mapping transformation jobs and dataset states.")

    col_btn, col_empty = st.columns([1, 4])
    refresh_clicked = False
    with col_btn:
        refresh_clicked = st.button("Refresh Lineage", key="btn_refresh_dag")

    if API_URL:
        lineage_data = _api_client().refresh_lineage() if refresh_clicked else _api_client().get_lineage()
        svg_code = lineage_data.get("svg")
        node_options = lineage_data["nodes"]
        node_details_map = lineage_data.get("node_details", {})
    else:
        pg = reload_graph() if refresh_clicked else get_graph()
        svg_code = pg.to_svg()
        node_options = sorted(list(pg.graph.nodes()))
        node_details_map = {}

    if svg_code:
        dag_panel = (
            '<div style="background-color: #fdfbf7; border: 1px solid rgba(24, 21, 18, 0.18); '
            'border-radius: 12px; padding: 20px 18px; margin: 6px 0 18px 0;">'
            '<div style="display: flex; justify-content: space-between; align-items: center; '
            "margin-bottom: 12px; font-family: 'JetBrains Mono', monospace; font-size: 12px; color: #544d44;\">"
            f"<span>Topological Lineage · {len(node_options)} nodes</span>"
            '<span><span style="display:inline-block;width:10px;height:10px;border-radius:3px;background:#141519;vertical-align:middle;margin-right:4px;"></span>Job &nbsp; '
            '<span style="display:inline-block;width:10px;height:10px;border-radius:50%;border:1px solid #181512;background:#fdfbf7;vertical-align:middle;margin-right:4px;"></span>Dataset</span>'
            f"</div>{svg_code}</div>"
        )
        st.markdown(dag_panel, unsafe_allow_html=True)

    st.markdown("---")
    st.markdown("#### Lineage Node Inspector")

    node_selected = st.selectbox(
        "Select node to trace dependencies",
        options=node_options,
        key="dag_node_selected",
    )

    col_anc, col_desc = st.columns(2, gap="large")
    escaped_node = html.escape(str(node_selected))

    if API_URL:
        details = node_details_map.get(node_selected, {})
        ancestors = details.get("ancestors", [])
        impact = details.get("impact", [])
    else:
        ancestors = pg.get_upstream_ancestors(node_selected)
        impact = pg.get_downstream_impact(node_selected)

    with col_anc:
        st.markdown(f"**Upstream Ancestors of `{escaped_node}`:**")
        if ancestors:
            for a in ancestors:
                st.markdown(f"- <span class='mono'>{html.escape(str(a))}</span>", unsafe_allow_html=True)
        else:
            st.caption("None (root input source)")

    with col_desc:
        st.markdown(f"**Downstream Blast Radius of `{escaped_node}`:**")
        if impact:
            for d in impact:
                st.markdown(f"- <span class='mono'>{html.escape(str(d))}</span>", unsafe_allow_html=True)
        else:
            st.caption("None (terminal pipeline dataset)")


# ═════════════════════════════════════════════════════════════
# TAB 3: EXECUTION LOGS
# ═════════════════════════════════════════════════════════════
with tab_runs:
    st.markdown("### Job Execution Records")
    st.caption("Telemetry logs recording execution duration, input/output row counts, and error types.")

    if API_URL:
        logs = _api_client().get_logs(limit=50)
    else:
        from db.connection import fetch_all
        logs = fetch_all("""
            SELECT execution_id, job_id, run_date, status, rows_read, rows_written,
                   duration_seconds, error_type, started_at
            FROM job_execution_logs
            ORDER BY execution_id DESC
            LIMIT 50
        """)
    if logs:
        df_logs = pd.DataFrame(logs)
        st.dataframe(df_logs, use_container_width=True, hide_index=True)
    else:
        st.caption("No execution logs recorded.")


# ═════════════════════════════════════════════════════════════
# TAB 4: AUDIT TRAIL & SYSTEM HEALTH
# ═════════════════════════════════════════════════════════════
with tab_audit:
    st.markdown("### Immutable Audit Log & Connection Pool Health")
    st.caption("Append-only authentication, RBAC denial, and recovery verification events alongside database pool metrics.")

    if API_URL:
        audit_payload = _api_client().get_audit(limit=50)
        ph = audit_payload.get("pool_health", {})
        events = audit_payload.get("events", [])
    else:
        from db.connection import pool_health
        from src.security.audit import fetch_audit_events
        ph = pool_health()
        events = fetch_audit_events(limit=50) if has_permission(current_role, "read_audit") else []

    pool_color = "#4ade80" if ph.get("reachable") and ph.get("is_valid") else "#f87171"
    st.markdown(f"""
    <div class="obsidian-banner">
        <div><span class="obs-label">Environment</span><br><span class="obs-mono">{html.escape(str(ph.get('environment')))}</span></div>
        <div><span class="obs-label">SSL Mode</span><br><span class="obs-mono">{html.escape(str(ph.get('sslmode')))}</span></div>
        <div><span class="obs-label">Pool Bounds</span><br><span class="obs-mono">{ph.get('pool_min')} .. {ph.get('pool_max')} conns</span></div>
        <div><span class="obs-label">Active / Idle</span><br><span class="obs-mono">{ph.get('connections_in_use')} / {ph.get('connections_idle')}</span></div>
        <div><span class="obs-label">Stmt Timeout</span><br><span class="obs-mono">{ph.get('statement_timeout_ms')} ms</span></div>
        <div><span class="obs-label">Health</span><br><span class="obs-mono" style="color: {pool_color};">{'HEALTHY' if ph.get('reachable') and ph.get('is_valid') else 'CHECK CONFIG'}</span></div>
    </div>
    """, unsafe_allow_html=True)

    if has_permission(current_role, "read_audit"):
        if events:
            df_audit = pd.DataFrame(events)
            st.dataframe(df_audit, use_container_width=True, hide_index=True)
        else:
            st.caption("No audit events recorded yet.")


# ═════════════════════════════════════════════════════════════
# TAB 5: FAULT SIMULATOR (ADMIN & NON-PROD ONLY)
# ═════════════════════════════════════════════════════════════
with tab_simulator:
    st.markdown("### Controlled Failure Simulation")
    st.caption("Inject controlled anomalies into raw data to benchmark detection and recovery.")

    if RUNTIME_ENV == "production":
        st.warning("Fault simulator is disabled when ENVIRONMENT=production.")
    elif not has_permission(current_role, "run_simulator"):
        st.warning("Admin privileges are required to inject synthetic faults or mutate raw scenario datasets.")
    else:
        sim_col1, sim_col2 = st.columns([1, 2], gap="large")

        with sim_col1:
            sim_date = st.date_input("Target Date", value=date.today(), key="sim_date_input")
            sim_scenario = st.selectbox(
                "Fault Scenario",
                options=["normal", "row_drop", "schema_drift", "null_spike", "duplicate", "missing_file"],
                index=0,
                key="sim_scenario_sb",
            )

        with sim_col2:
            descriptions = {
                "normal": "Clean baseline data. All rows, null rates, and schemas adhere to SLAs.",
                "row_drop": "Drops 80% of customer records to simulate upstream ingestion failure.",
                "schema_drift": "Mutates customer_id from integer to string ('CUST_1234') to simulate contract drift.",
                "null_spike": "Injects 60% null values into order revenue column to simulate currency service failure.",
                "duplicate": "Duplicates 30% of customer records to simulate double-processing errors.",
                "missing_file": "Omits the raw orders file to simulate source delivery failure."
            }
            st.markdown(f"**Scenario Impact:** {descriptions[sim_scenario]}")
            run_checks_after = st.checkbox(
                "Run monitoring checks & auto-RCA after pipeline execution",
                value=True,
                key="sim_run_monitoring",
            )

            if st.button("Execute Pipeline Run", type="primary", key="btn_sim_run"):
                with st.spinner("Generating scenario data, executing pipeline jobs, and running monitoring..."):
                    if API_URL:
                        sim_res = _api_client().run_simulator(
                            str(sim_date),
                            sim_scenario,
                            run_monitoring_checks=run_checks_after,
                        )
                        st.session_state["last_sim_result"] = sim_res
                    else:
                        from data.generator import generate_data
                        from pipelines.run_pipeline import run_pipeline
                        from src.monitoring.monitor import run_monitoring
                        from src.security.audit import record_audit_event

                        generate_data(scenario=sim_scenario, run_date=sim_date, seed=99)
                        run_res = run_pipeline(sim_date)
                        incidents_opened = run_monitoring(sim_date) if run_checks_after else []
                        record_audit_event(
                            actor=current_email,
                            actor_role=current_role,
                            action="simulator_executed",
                            resource_type="pipeline_run",
                            resource_id=str(sim_date),
                            outcome="success",
                            details={
                                "scenario": sim_scenario,
                                "overall": run_res["overall"],
                                "incidents_opened": len(incidents_opened),
                            },
                        )
                        st.session_state["last_sim_result"] = {
                            "run_date": str(sim_date),
                            "scenario": sim_scenario,
                            "overall": run_res["overall"],
                            "incidents_opened": len(incidents_opened),
                        }
                    st.rerun()

            if "last_sim_result" in st.session_state:
                sim_res = st.session_state["last_sim_result"]
                st.success(
                    f"Pipeline executed for {sim_res['run_date']} ({sim_res['scenario']}). "
                    f"Overall status: {sim_res['overall']} | Incidents opened: {sim_res['incidents_opened']}."
                )
