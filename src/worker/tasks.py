"""
Postgres-Backed Asynchronous Recovery Worker Queue
==================================================
Provides transactional task queuing (`recovery_tasks`), non-overlapping horizontal
execution via `FOR UPDATE SKIP LOCKED`, active-incident deduplication, and
graceful signal-aware daemon execution.
"""

import argparse
import json
import os
from pathlib import Path
import signal
import socket
import sys
import threading
import time
from typing import Any, Optional

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import connection_ctx, fetch_all, fetch_one_returning
from src.recovery.recovery_engine import RecoveryEngine
from src.security.audit import record_audit_event
from src.security.auth import require_permission
from src.security.sanitizer import redact_sensitive_text


def enqueue_recovery_task(
    incident_id: int,
    requested_by: str,
    requested_role: str,
    force: bool = False,
    override_reason: Optional[str] = None,
) -> dict[str, Any]:
    """
    Validate RBAC + safety preconditions, then atomically enqueue a recovery task.
    Guarantees at most one queued/running recovery task per incident via
    `idx_recovery_tasks_active_incident`.
    """
    actor_clean = (requested_by or "").strip()
    if not actor_clean:
        raise ValueError("requested_by identity is required.")

    require_permission(
        requested_role,
        "execute_recovery",
        actor=actor_clean,
        resource_type="incident",
        resource_id=str(incident_id),
    )

    reason_clean = (override_reason or "").strip() if override_reason else ""
    if force:
        require_permission(
            requested_role,
            "admin_override",
            actor=actor_clean,
            resource_type="incident",
            resource_id=str(incident_id),
        )
        if len(reason_clean) < 5:
            raise ValueError("override_reason (>= 5 chars) is required when force=True.")

    engine = RecoveryEngine()
    plan = engine.generate_recovery_plan(incident_id)
    if "error" in plan:
        raise LookupError(plan["error"])

    if not plan.get("is_safe_to_execute") and not force:
        record_audit_event(
            actor=actor_clean,
            actor_role=requested_role,
            action="recovery_blocked",
            resource_type="incident",
            resource_id=str(incident_id),
            outcome="blocked",
            details={
                "target_job": plan.get("target_job"),
                "validation_errors": plan.get("validation_errors", []),
            },
        )
        return {
            "enqueued": False,
            "already_active": False,
            "blocked": True,
            "validation_errors": plan.get("validation_errors", []),
        }

    task_type = "admin_override" if force else "execute_recovery"
    payload = {
        "target_job": plan.get("target_job"),
        "execution_order": plan.get("execution_order", []),
        "incident_date": plan.get("incident_date"),
    }

    inserted = fetch_one_returning(
        """
        INSERT INTO recovery_tasks
            (incident_id, task_type, status, requested_by, requested_role, force, override_reason, payload)
        VALUES (%s, %s, 'queued', %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (incident_id) WHERE status IN ('queued', 'running')
        DO NOTHING
        RETURNING task_id, incident_id, task_type, status, requested_by, requested_role,
                  force, override_reason, payload, attempts, created_at
        """,
        (
            incident_id,
            task_type,
            actor_clean[:200],
            requested_role[:30],
            bool(force),
            reason_clean or None,
            json.dumps(payload),
        ),
    )

    if inserted is not None:
        record_audit_event(
            actor=actor_clean,
            actor_role=requested_role,
            action="recovery_task_queued",
            resource_type="recovery_task",
            resource_id=str(inserted["task_id"]),
            outcome="success",
            details={"incident_id": incident_id, "task_type": task_type, "force": force},
        )
        return {"enqueued": True, "already_active": False, "blocked": False, "task": inserted}

    existing = fetch_all(
        """
        SELECT task_id, incident_id, task_type, status, requested_by, requested_role,
               force, override_reason, payload, attempts, created_at, started_at
        FROM recovery_tasks
        WHERE incident_id = %s AND status IN ('queued', 'running')
        ORDER BY task_id DESC
        LIMIT 1
        """,
        (incident_id,),
    )
    return {
        "enqueued": False,
        "already_active": True,
        "blocked": False,
        "task": existing[0] if existing else None,
    }


def get_task(task_id: int) -> Optional[dict[str, Any]]:
    """Fetch a single recovery task by ID."""
    rows = fetch_all(
        """
        SELECT task_id, incident_id, task_type, status, requested_by, requested_role,
               force, override_reason, payload, result, error_message,
               worker_id, attempts, created_at, started_at, finished_at
        FROM recovery_tasks
        WHERE task_id = %s
        """,
        (task_id,),
    )
    return rows[0] if rows else None


def list_tasks(limit: int = 30, incident_id: Optional[int] = None) -> list[dict[str, Any]]:
    """List recent recovery tasks up to a bounded limit."""
    safe_limit = max(1, min(int(limit), 200))
    if incident_id is not None:
        return fetch_all(
            """
            SELECT task_id, incident_id, task_type, status, requested_by, requested_role,
                   force, payload, result, error_message, worker_id, attempts,
                   created_at, started_at, finished_at
            FROM recovery_tasks
            WHERE incident_id = %s
            ORDER BY task_id DESC
            LIMIT %s
            """,
            (incident_id, safe_limit),
        )
    return fetch_all(
        """
        SELECT task_id, incident_id, task_type, status, requested_by, requested_role,
               force, payload, result, error_message, worker_id, attempts,
               created_at, started_at, finished_at
        FROM recovery_tasks
        ORDER BY task_id DESC
        LIMIT %s
        """,
        (safe_limit,),
    )


def claim_next_task(worker_id: str) -> Optional[dict[str, Any]]:
    """Atomically claim the oldest queued recovery task using `FOR UPDATE SKIP LOCKED`."""
    with connection_ctx(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH next_task AS (
                    SELECT task_id
                    FROM recovery_tasks
                    WHERE status = 'queued'
                    ORDER BY created_at ASC, task_id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE recovery_tasks rt
                SET status = 'running',
                    worker_id = %s,
                    started_at = NOW(),
                    attempts = rt.attempts + 1
                FROM next_task
                WHERE rt.task_id = next_task.task_id
                RETURNING rt.task_id, rt.incident_id, rt.task_type, rt.requested_by,
                          rt.requested_role, rt.force, rt.override_reason
                """,
                (worker_id[:120],),
            )
            row = cur.fetchone()
    if not row:
        return None
    return {
        "task_id": row[0],
        "incident_id": row[1],
        "task_type": row[2],
        "requested_by": row[3],
        "requested_role": row[4],
        "force": row[5],
        "override_reason": row[6],
    }


def process_one(worker_id: str = "worker-local") -> Optional[dict[str, Any]]:
    """Claim and execute a single queued recovery task cleanly."""
    task = claim_next_task(worker_id)
    if not task:
        return None

    task_id = task["task_id"]
    incident_id = task["incident_id"]
    engine = RecoveryEngine()

    try:
        if task["task_type"] == "admin_override" or task["force"]:
            outcome = engine.admin_force_recovery(
                incident_id=incident_id,
                admin_user=task["requested_by"],
                reason=task["override_reason"] or "Authorized async admin override",
                actor_role=task["requested_role"],
            )
        else:
            outcome = engine.execute_recovery(
                incident_id=incident_id,
                approved_by=task["requested_by"],
                force=False,
                actor_role=task["requested_role"],
            )

        succeeded = bool(outcome.get("is_resolved"))
        final_status = "succeeded" if succeeded else "failed"
        err_msg = None if succeeded else redact_sensitive_text(outcome.get("notes") or outcome.get("error"))

        updated = fetch_one_returning(
            """
            UPDATE recovery_tasks
            SET status = %s,
                result = %s::jsonb,
                error_message = %s,
                finished_at = NOW()
            WHERE task_id = %s
            RETURNING task_id, incident_id, task_type, status, worker_id,
                      result, error_message, finished_at
            """,
            (final_status, json.dumps(outcome, default=str), err_msg, task_id),
        )
        return updated

    except Exception as exc:
        safe_err = redact_sensitive_text(f"{type(exc).__name__}: {exc}")
        record_audit_event(
            actor=task["requested_by"],
            actor_role=task["requested_role"],
            action="recovery_task_failed",
            resource_type="recovery_task",
            resource_id=str(task_id),
            outcome="failed",
            details={"incident_id": incident_id, "error": safe_err},
        )
        return fetch_one_returning(
            """
            UPDATE recovery_tasks
            SET status = 'failed',
                error_message = %s,
                finished_at = NOW()
            WHERE task_id = %s
            RETURNING task_id, incident_id, task_type, status, worker_id,
                      result, error_message, finished_at
            """,
            (safe_err, task_id),
        )


def run_worker_loop(
    poll_interval: float = 1.5,
    worker_id: Optional[str] = None,
    stop_event: Optional[threading.Event] = None,
) -> None:
    """Poll `recovery_tasks` until stopped, processing queued jobs sequentially."""
    resolved_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
    stopper = stop_event or threading.Event()
    interval = max(0.2, float(poll_interval))
    print(f"[Worker:{resolved_id}] Started recovery queue consumer (poll={interval}s)")

    while not stopper.is_set():
        processed = process_one(resolved_id)
        if processed is None:
            stopper.wait(interval)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Celestia async recovery queue worker")
    parser.add_argument("--worker-id", default=None, help="Explicit worker identifier")
    parser.add_argument(
        "--poll-seconds",
        type=float,
        default=float(os.environ.get("WORKER_POLL_SECONDS", 1.5)),
        help="Sleep interval when queue is empty",
    )
    parser.add_argument("--once", action="store_true", help="Process at most one queued task and exit")
    args = parser.parse_args()

    wid = args.worker_id or f"{socket.gethostname()}-{os.getpid()}"
    if args.once:
        res = process_one(wid)
        print("Processed task:", res)
    else:
        stop_evt = threading.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, lambda *_args: stop_evt.set())
            except Exception:
                pass
        run_worker_loop(poll_interval=args.poll_seconds, worker_id=wid, stop_event=stop_evt)
