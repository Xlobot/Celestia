"""
Celestia FastAPI Control-Plane Service
======================================
Separates HTTP control plane, Bearer auth, RBAC enforcement, rate limiting,
and async task dispatch cleanly from the Streamlit console UI.
"""

from collections import defaultdict, deque
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable, Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import ENVIRONMENT, fetch_all, pool_health
from src.graph.pipeline_graph import PipelineGraph
from src.llm.assistant import DiagnosticAssistant
from src.recovery.recovery_engine import RecoveryEngine
from src.security.audit import fetch_audit_events, record_audit_event
from src.security.auth import (
    authenticate_user,
    count_users,
    has_permission,
    initialize_first_admin,
    issue_access_token,
    verify_access_token,
)
from src.security.sanitizer import redact_sensitive_text
from src.worker.tasks import enqueue_recovery_task, get_task, list_tasks

API_RATE_LIMIT_PER_MIN = max(10, int(os.environ.get("API_RATE_LIMIT_PER_MIN", 60)))


# ─────────────────────────────────────────────────────────────
# SLIDING-WINDOW RATE LIMITER & AUTH DEPENDENCIES
# ─────────────────────────────────────────────────────────────
class SlidingWindowRateLimiter:
    """Thread-safe bounded in-memory sliding-window rate limiter."""

    def __init__(self, max_requests: int = 60, window_seconds: int = 60, max_buckets: int = 2048):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.max_buckets = max_buckets
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[float]] = defaultdict(deque)

    def check(self, key: str) -> None:
        now = time.monotonic()
        cutoff = now - self.window_seconds
        with self._lock:
            if len(self._buckets) > self.max_buckets:
                stale_keys = [k for k, dq in self._buckets.items() if not dq or dq[-1] < cutoff]
                for sk in stale_keys:
                    del self._buckets[sk]
            dq = self._buckets[key]
            while dq and dq[0] < cutoff:
                dq.popleft()
            if len(dq) >= self.max_requests:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="Rate limit exceeded. Retry shortly.",
                )
            dq.append(now)

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()


login_rate_limiter = SlidingWindowRateLimiter(
    max_requests=min(API_RATE_LIMIT_PER_MIN, 30),
    window_seconds=60,
)
mutation_rate_limiter = SlidingWindowRateLimiter(
    max_requests=API_RATE_LIMIT_PER_MIN,
    window_seconds=60,
)

_bearer_scheme = HTTPBearer(auto_error=False)


def _client_key(request: Request, suffix: str) -> str:
    host = request.client.host if request.client else "unknown"
    return f"{host}:{suffix}"


def _enforce_login_rate(request: Request) -> None:
    login_rate_limiter.check(_client_key(request, "auth"))


def _enforce_mutation_rate(request: Request) -> None:
    mutation_rate_limiter.check(_client_key(request, "mutate"))


def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer_scheme),
) -> dict[str, Any]:
    if not credentials or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid Authorization Bearer token.",
        )
    user = verify_access_token(credentials.credentials)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired access token.",
        )
    return user


def require_perm(permission: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
    def _checker(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
        if not has_permission(user["role"], permission):
            record_audit_event(
                actor=user["email"],
                actor_role=user["role"],
                action="rbac_denied",
                resource_type="api_endpoint",
                resource_id=permission,
                outcome="denied",
                details={"required_permission": permission},
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied: role '{user['role']}' lacks '{permission}'.",
            )
        return user

    return _checker


# ─────────────────────────────────────────────────────────────
# PYDANTIC REQUEST SCHEMAS
# ─────────────────────────────────────────────────────────────
class InitAdminRequest(BaseModel):
    email: str = Field(..., min_length=5, max_length=200)
    display_name: str = Field(..., min_length=1, max_length=200)
    password: str = Field(..., min_length=10, max_length=256)


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=200)
    password: str = Field(..., min_length=1, max_length=256)


class RecoverRequest(BaseModel):
    force: bool = False
    reason: Optional[str] = Field(default=None, max_length=500)


class SimulatorRequest(BaseModel):
    run_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    scenario: str = Field(
        ...,
        pattern=r"^(normal|row_drop|schema_drift|null_spike|duplicate|missing_file)$",
    )
    run_monitoring_checks: bool = True


# ─────────────────────────────────────────────────────────────
# FASTAPI APPLICATION & SECURITY HEADERS
# ─────────────────────────────────────────────────────────────
app = FastAPI(
    title="Celestia Pipeline Reliability & RCA Control Plane",
    version="2.0.0",
    docs_url="/docs" if ENVIRONMENT == "development" else None,
    redoc_url=None,
)


@app.middleware("http")
async def add_security_headers(request: Request, call_next) -> Response:
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    return response


# ─────────────────────────────────────────────────────────────
# HEALTH & READINESS PROBES
# ─────────────────────────────────────────────────────────────
@app.get("/healthz")
def healthz() -> dict[str, Any]:
    return {"status": "ok", "environment": ENVIRONMENT}


@app.get("/readyz")
def readyz(response: Response) -> dict[str, Any]:
    ph = pool_health()
    if not ph.get("reachable") or not ph.get("is_valid"):
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {
        "status": "ready" if (ph.get("reachable") and ph.get("is_valid")) else "degraded",
        "pool": ph,
    }


# ─────────────────────────────────────────────────────────────
# AUTHENTICATION & BOOTSTRAP ROUTES
# ─────────────────────────────────────────────────────────────
@app.get("/api/v1/auth/status")
def auth_status() -> dict[str, Any]:
    return {"initialized": count_users() > 0, "environment": ENVIRONMENT}


@app.post("/api/v1/auth/initialize", status_code=status.HTTP_201_CREATED)
def auth_initialize(body: InitAdminRequest, _rate: None = Depends(_enforce_login_rate)) -> dict[str, Any]:
    try:
        initialize_first_admin(body.email, body.display_name, body.password)
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))

    auth_res = authenticate_user(body.email, body.password)
    if not auth_res.get("authenticated"):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Initialization login failed.")
    token, expires_at = issue_access_token(auth_res["user"])
    return {"access_token": token, "token_type": "bearer", "expires_at": expires_at, "user": auth_res["user"]}


@app.post("/api/v1/auth/login")
def auth_login(body: LoginRequest, _rate: None = Depends(_enforce_login_rate)) -> dict[str, Any]:
    res = authenticate_user(body.email, body.password)
    if not res.get("authenticated"):
        code = status.HTTP_423_LOCKED if "locked" in res.get("error", "").lower() else status.HTTP_401_UNAUTHORIZED
        raise HTTPException(status_code=code, detail=res.get("error", "Authentication failed."))
    token, expires_at = issue_access_token(res["user"])
    return {"access_token": token, "token_type": "bearer", "expires_at": expires_at, "user": res["user"]}


@app.get("/api/v1/auth/me")
def auth_me(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
    return {"user": user}


# ─────────────────────────────────────────────────────────────
# KPIs, INCIDENTS, DIAGNOSTICS & ASYNC RECOVERY
# ─────────────────────────────────────────────────────────────
@app.get("/api/v1/kpis")
def api_kpis(_user: dict[str, Any] = Depends(require_perm("read_incidents"))) -> dict[str, Any]:
    jobs_total = fetch_all("SELECT COUNT(*) AS c FROM pipeline_jobs")[0]["c"]
    jobs_active = fetch_all("SELECT COUNT(*) AS c FROM pipeline_jobs WHERE is_active = TRUE")[0]["c"]
    inc_total = fetch_all("SELECT COUNT(*) AS c FROM incidents")[0]["c"]
    inc_open = fetch_all("SELECT COUNT(*) AS c FROM incidents WHERE status IN ('open', 'investigating')")[0]["c"]
    inc_resolved = fetch_all("SELECT COUNT(*) AS c FROM incidents WHERE status = 'resolved'")[0]["c"]
    return {
        "jobs_total": int(jobs_total),
        "jobs_active": int(jobs_active),
        "incidents_total": int(inc_total),
        "incidents_open": int(inc_open),
        "incidents_resolved": int(inc_resolved),
    }


@app.get("/api/v1/incidents")
def api_list_incidents(
    status_filter: str = Query(default="active", pattern=r"^(active|resolved|all)$"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    _user: dict[str, Any] = Depends(require_perm("read_incidents")),
) -> dict[str, Any]:
    where = ""
    if status_filter == "active":
        where = "WHERE status IN ('open', 'investigating')"
    elif status_filter == "resolved":
        where = "WHERE status = 'resolved'"

    items = fetch_all(
        f"""
        SELECT incident_id, run_date, trigger_type, severity, status,
               affected_datasets, ranked_causes, llm_explanation, llm_recommendation,
               resolved_by, resolution_notes, detected_at
        FROM incidents
        {where}
        ORDER BY incident_id DESC
        LIMIT %s OFFSET %s
        """,
        (limit, offset),
    )
    return {"items": items, "count": len(items), "status_filter": status_filter}


@app.get("/api/v1/incidents/{incident_id}/plan")
def api_recovery_plan(
    incident_id: int,
    _user: dict[str, Any] = Depends(require_perm("read_incidents")),
) -> dict[str, Any]:
    plan = RecoveryEngine().generate_recovery_plan(incident_id)
    if "error" in plan:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=plan["error"])
    return plan


@app.post("/api/v1/incidents/{incident_id}/briefing")
def api_generate_briefing(
    incident_id: int,
    _rate: None = Depends(_enforce_mutation_rate),
    user: dict[str, Any] = Depends(require_perm("generate_briefing")),
) -> dict[str, Any]:
    res = DiagnosticAssistant().generate_explanation(
        incident_id,
        actor=user["email"],
        actor_role=user["role"],
    )
    if "error" in res:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=res["error"])
    return res


@app.post("/api/v1/incidents/{incident_id}/recover", status_code=status.HTTP_202_ACCEPTED)
def api_enqueue_recovery(
    incident_id: int,
    body: RecoverRequest,
    _rate: None = Depends(_enforce_mutation_rate),
    user: dict[str, Any] = Depends(require_perm("execute_recovery")),
) -> dict[str, Any]:
    if body.force and not has_permission(user["role"], "admin_override"):
        record_audit_event(
            actor=user["email"],
            actor_role=user["role"],
            action="rbac_denied",
            resource_type="incident",
            resource_id=str(incident_id),
            outcome="denied",
            details={"required_permission": "admin_override"},
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin override privilege required when force=true.",
        )

    try:
        enqueue_res = enqueue_recovery_task(
            incident_id=incident_id,
            requested_by=user["email"],
            requested_role=user["role"],
            force=body.force,
            override_reason=body.reason,
        )
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))

    if enqueue_res.get("blocked"):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"message": "Recovery blocked by safety preconditions.", "validation_errors": enqueue_res["validation_errors"]},
        )
    return enqueue_res


@app.get("/api/v1/tasks")
def api_list_tasks(
    incident_id: Optional[int] = None,
    limit: int = Query(default=30, ge=1, le=200),
    _user: dict[str, Any] = Depends(require_perm("read_incidents")),
) -> dict[str, Any]:
    return {"items": list_tasks(limit=limit, incident_id=incident_id)}


@app.get("/api/v1/tasks/{task_id}")
def api_get_task(
    task_id: int,
    _user: dict[str, Any] = Depends(require_perm("read_incidents")),
) -> dict[str, Any]:
    task = get_task(task_id)
    if not task:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Task #{task_id} not found.")
    return task


# ─────────────────────────────────────────────────────────────
# LINEAGE, EXECUTION LOGS, AUDIT & SIMULATOR
# ─────────────────────────────────────────────────────────────
_GRAPH_SINGLETON = PipelineGraph()


@app.get("/api/v1/lineage")
def api_lineage(_user: dict[str, Any] = Depends(require_perm("read_dag"))) -> dict[str, Any]:
    _GRAPH_SINGLETON.refresh_if_stale()
    nodes = sorted(list(_GRAPH_SINGLETON.graph.nodes()))
    node_details = {
        n: {
            "ancestors": _GRAPH_SINGLETON.get_upstream_ancestors(n),
            "impact": _GRAPH_SINGLETON.get_downstream_impact(n),
        }
        for n in nodes
    }
    return {
        "nodes": nodes,
        "node_details": node_details,
        "mermaid": _GRAPH_SINGLETON.to_mermaid(),
        "svg": _GRAPH_SINGLETON.to_svg(),
    }


@app.post("/api/v1/lineage/refresh")
def api_refresh_lineage(_user: dict[str, Any] = Depends(require_perm("read_dag"))) -> dict[str, Any]:
    _GRAPH_SINGLETON.load_from_db()
    nodes = sorted(list(_GRAPH_SINGLETON.graph.nodes()))
    node_details = {
        n: {
            "ancestors": _GRAPH_SINGLETON.get_upstream_ancestors(n),
            "impact": _GRAPH_SINGLETON.get_downstream_impact(n),
        }
        for n in nodes
    }
    return {
        "nodes": nodes,
        "node_details": node_details,
        "mermaid": _GRAPH_SINGLETON.to_mermaid(),
        "svg": _GRAPH_SINGLETON.to_svg(),
    }


@app.get("/api/v1/logs")
def api_execution_logs(
    limit: int = Query(default=50, ge=1, le=250),
    _user: dict[str, Any] = Depends(require_perm("read_logs")),
) -> dict[str, Any]:
    rows = fetch_all(
        """
        SELECT execution_id, job_id, run_date, status, rows_read, rows_written,
               duration_seconds, error_type, started_at
        FROM job_execution_logs
        ORDER BY execution_id DESC
        LIMIT %s
        """,
        (limit,),
    )
    return {"items": rows}


@app.get("/api/v1/audit")
def api_audit(
    limit: int = Query(default=50, ge=1, le=200),
    _user: dict[str, Any] = Depends(require_perm("read_audit")),
) -> dict[str, Any]:
    return {"pool_health": pool_health(), "events": fetch_audit_events(limit=limit)}


@app.post("/api/v1/simulator/run")
def api_simulator_run(
    body: SimulatorRequest,
    _rate: None = Depends(_enforce_mutation_rate),
    user: dict[str, Any] = Depends(require_perm("run_simulator")),
) -> dict[str, Any]:
    if ENVIRONMENT == "production":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Fault simulator is disabled when ENVIRONMENT=production.",
        )

    from datetime import date as _date
    from data.generator import generate_data
    from pipelines.run_pipeline import run_pipeline
    from src.monitoring.monitor import run_monitoring

    target_date = _date.fromisoformat(body.run_date)
    generate_data(scenario=body.scenario, run_date=target_date, seed=99)
    run_res = run_pipeline(target_date)
    opened = run_monitoring(target_date) if body.run_monitoring_checks else []

    record_audit_event(
        actor=user["email"],
        actor_role=user["role"],
        action="simulator_executed",
        resource_type="pipeline_run",
        resource_id=str(target_date),
        outcome="success",
        details={
            "scenario": body.scenario,
            "overall": run_res["overall"],
            "incidents_opened": len(opened),
        },
    )
    return {
        "run_date": str(target_date),
        "scenario": body.scenario,
        "overall": run_res["overall"],
        "incidents_opened": len(opened),
    }
