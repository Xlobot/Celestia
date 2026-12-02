"""
Immutable Security & Operations Audit Logger
============================================
Appends security-sensitive and operational events to PostgreSQL `audit_events`.
"""

import json
from pathlib import Path
import sys
from typing import Any, Optional

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import execute_returning, fetch_all
from src.security.sanitizer import sanitize_details

VALID_OUTCOMES = ("success", "denied", "blocked", "failed")


def record_audit_event(
    actor: str,
    actor_role: str,
    action: str,
    resource_type: str,
    resource_id: Optional[str] = None,
    outcome: str = "success",
    details: Optional[dict[str, Any]] = None,
) -> Optional[int]:
    """Append an immutable audit record to `audit_events`."""
    safe_outcome = outcome if outcome in VALID_OUTCOMES else "failed"
    safe_details = sanitize_details(details or {})
    return execute_returning(
        """
        INSERT INTO audit_events
            (actor, actor_role, action, resource_type, resource_id, outcome, details)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        RETURNING event_id
        """,
        (
            (actor or "anonymous")[:200],
            (actor_role or "unknown")[:30],
            action[:100],
            resource_type[:100],
            resource_id[:200] if resource_id else None,
            safe_outcome,
            json.dumps(safe_details, default=str),
        ),
    )


def fetch_audit_events(limit: int = 50, action: Optional[str] = None) -> list[dict[str, Any]]:
    """Fetch most recent audit events up to a bounded limit."""
    safe_limit = max(1, min(int(limit), 500))
    if action:
        return fetch_all(
            """
            SELECT event_id, event_time, actor, actor_role, action,
                   resource_type, resource_id, outcome, details
            FROM audit_events
            WHERE action = %s
            ORDER BY event_id DESC
            LIMIT %s
            """,
            (action, safe_limit),
        )
    return fetch_all(
        """
        SELECT event_id, event_time, actor, actor_role, action,
               resource_type, resource_id, outcome, details
        FROM audit_events
        ORDER BY event_id DESC
        LIMIT %s
        """,
        (safe_limit,),
    )
