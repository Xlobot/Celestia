"""
Authentication & Role-Based Access Control (RBAC)
=================================================
Provides OWASP-aligned PBKDF2-HMAC-SHA256 password hashing, brute-force account
lockout, Postgres user persistence (`auth_users`), first-time admin initialization,
and RBAC permission checks audited to `audit_events`.
"""

import argparse
import base64
from datetime import datetime, timedelta, timezone
import getpass
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import sys
from typing import Any, Optional

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import ENVIRONMENT, connection_ctx, execute, fetch_all, fetch_one_returning
from src.security.audit import record_audit_event
from src.security.sanitizer import normalize_email

VALID_ROLES = ("viewer", "operator", "admin")

_VIEWER_PERMS = frozenset({"read_incidents", "read_dag", "read_logs", "read_audit"})
_OPERATOR_PERMS = _VIEWER_PERMS | frozenset({"generate_briefing", "execute_recovery"})
_ADMIN_PERMS = _OPERATOR_PERMS | frozenset({"admin_override", "run_simulator", "manage_users"})

ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    "viewer": _VIEWER_PERMS,
    "operator": _OPERATOR_PERMS,
    "admin": _ADMIN_PERMS,
}

PBKDF2_ITERATIONS = 600_000
MIN_PASSWORD_LENGTH = max(8, int(os.environ.get("AUTH_MIN_PASSWORD_LENGTH", 10)))
MAX_FAILED_ATTEMPTS = max(3, int(os.environ.get("AUTH_MAX_FAILED_ATTEMPTS", 5)))
LOCKOUT_MINUTES = max(1, int(os.environ.get("AUTH_LOCKOUT_MINUTES", 15)))
SESSION_TTL_MINUTES = max(5, int(os.environ.get("AUTH_SESSION_TTL_MINUTES", 60)))

_DEV_EPHEMERAL_TOKEN_SECRET: Optional[bytes] = None


def _get_token_secret() -> bytes:
    """Resolve signing key for stateless HMAC-SHA256 Bearer tokens."""
    global _DEV_EPHEMERAL_TOKEN_SECRET
    env_secret = os.environ.get("AUTH_TOKEN_SECRET", "").strip()
    if ENVIRONMENT in ("production", "staging"):
        if len(env_secret) < 32:
            raise RuntimeError("AUTH_TOKEN_SECRET must be at least 32 characters in production/staging.")
        return env_secret.encode("utf-8")
    if env_secret:
        return env_secret.encode("utf-8")
    if _DEV_EPHEMERAL_TOKEN_SECRET is None:
        _DEV_EPHEMERAL_TOKEN_SECRET = secrets.token_bytes(32)
    return _DEV_EPHEMERAL_TOKEN_SECRET


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    pad = "=" * (-len(encoded) % 4)
    return base64.urlsafe_b64decode(encoded + pad)


def issue_access_token(user: dict[str, Any], ttl_minutes: Optional[int] = None) -> tuple[str, str]:
    """Sign a stateless HMAC-SHA256 Bearer token and return `(token, expires_at_iso)`."""
    ttl = SESSION_TTL_MINUTES if ttl_minutes is None else max(1, int(ttl_minutes))
    now_utc = datetime.now(timezone.utc)
    exp_dt = now_utc + timedelta(minutes=ttl)
    header = _b64url_encode(json.dumps({"alg": "HS256", "typ": "CELESTIA"}, separators=(",", ":")).encode("utf-8"))
    payload = _b64url_encode(
        json.dumps(
            {
                "sub": str(user["user_id"]),
                "email": user["email"],
                "display_name": user.get("display_name", ""),
                "role": user["role"],
                "iat": int(now_utc.timestamp()),
                "exp": int(exp_dt.timestamp()),
                "jti": secrets.token_hex(8),
            },
            separators=(",", ":"),
        ).encode("utf-8")
    )
    signing_input = f"{header}.{payload}".encode("ascii")
    sig = _b64url_encode(hmac.new(_get_token_secret(), signing_input, hashlib.sha256).digest())
    return f"{header}.{payload}.{sig}", exp_dt.isoformat()


def verify_access_token(token: str) -> Optional[dict[str, Any]]:
    """Verify HMAC signature, expiration, and live account state for a Bearer token."""
    if not token or not isinstance(token, str):
        return None
    parts = token.strip().split(".")
    if len(parts) != 3:
        return None
    header_b64, payload_b64, sig_b64 = parts
    try:
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        expected_sig = _b64url_encode(hmac.new(_get_token_secret(), signing_input, hashlib.sha256).digest())
        if not hmac.compare_digest(sig_b64, expected_sig):
            return None
        claims = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
        now_ts = int(datetime.now(timezone.utc).timestamp())
        if int(claims.get("exp", 0)) <= now_ts:
            return None
        email = claims.get("email")
        rows = fetch_all(
            "SELECT user_id, email, display_name, role, is_active FROM auth_users WHERE LOWER(email) = LOWER(%s)",
            (email,),
        )
        if not rows or not rows[0]["is_active"]:
            return None
        db_user = rows[0]
        return {
            "user_id": db_user["user_id"],
            "email": db_user["email"],
            "display_name": db_user["display_name"],
            "role": db_user["role"],
            "exp": int(claims["exp"]),
        }
    except Exception:
        return None


def hash_password(password: str, iterations: int = PBKDF2_ITERATIONS) -> str:
    """Hash a plaintext password using PBKDF2-HMAC-SHA256 with a random 16-byte salt."""
    if not isinstance(password, str) or len(password) < MIN_PASSWORD_LENGTH:
        raise ValueError(f"Password must be at least {MIN_PASSWORD_LENGTH} characters long.")
    salt = secrets.token_bytes(16)
    derived = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return f"pbkdf2_sha256${iterations}${salt.hex()}${derived.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Constant-time verification against a stored PBKDF2-SHA256 digest string."""
    if not password or not stored_hash:
        return False
    try:
        algo, iter_str, salt_hex, expected_hex = stored_hash.split("$", 3)
        if algo != "pbkdf2_sha256":
            return False
        iterations = int(iter_str)
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(expected_hex)
    except Exception:
        return False
    candidate = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return hmac.compare_digest(candidate, expected)


def count_users() -> int:
    """Return total registered authentication accounts."""
    rows = fetch_all("SELECT COUNT(*) AS c FROM auth_users")
    return int(rows[0]["c"]) if rows else 0


def create_or_update_user(
    email: str,
    display_name: str,
    role: str,
    password: str,
    actor: str = "system",
    actor_role: str = "admin",
) -> dict[str, Any]:
    """Create or update an RBAC user account with salted PBKDF2 password hashing."""
    if role not in VALID_ROLES:
        raise ValueError(f"Role must be one of {VALID_ROLES}.")
    clean_email = normalize_email(email)
    clean_name = (display_name or "").strip()
    if not clean_name:
        raise ValueError("Display name is required.")
    pw_hash = hash_password(password)

    user = fetch_one_returning(
        """
        INSERT INTO auth_users (email, display_name, role, password_hash, is_active, failed_attempts, locked_until)
        VALUES (%s, %s, %s, %s, TRUE, 0, NULL)
        ON CONFLICT (email) DO UPDATE SET
            display_name = EXCLUDED.display_name,
            role = EXCLUDED.role,
            password_hash = EXCLUDED.password_hash,
            is_active = TRUE,
            failed_attempts = 0,
            locked_until = NULL,
            updated_at = NOW()
        RETURNING user_id, email, display_name, role, is_active
        """,
        (clean_email, clean_name[:200], role, pw_hash),
    )
    record_audit_event(
        actor=actor,
        actor_role=actor_role,
        action="user_provisioned",
        resource_type="auth_user",
        resource_id=clean_email,
        outcome="success",
        details={"role": role, "display_name": clean_name[:200]},
    )
    return user


def initialize_first_admin(email: str, display_name: str, password: str) -> dict[str, Any]:
    """
    Bootstrap the very first administrator account atomically.
    Refuses execution once any user already exists in `auth_users`.
    """
    clean_email = normalize_email(email)
    clean_name = (display_name or "").strip()
    if not clean_name:
        raise ValueError("Display name is required.")
    pw_hash = hash_password(password)

    with connection_ctx(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("LOCK TABLE auth_users IN EXCLUSIVE MODE")
            cur.execute("SELECT COUNT(*) FROM auth_users")
            existing = cur.fetchone()[0]
            if existing > 0:
                raise PermissionError("Initial admin bootstrap is disabled once users exist.")
            cur.execute(
                """
                INSERT INTO auth_users (email, display_name, role, password_hash, is_active)
                VALUES (%s, %s, 'admin', %s, TRUE)
                RETURNING user_id, email, display_name, role
                """,
                (clean_email, clean_name[:200], pw_hash),
            )
            row = cur.fetchone()

    record_audit_event(
        actor=clean_email,
        actor_role="admin",
        action="first_admin_initialized",
        resource_type="auth_user",
        resource_id=clean_email,
        outcome="success",
        details={"role": "admin"},
    )
    return {
        "user_id": row[0],
        "email": row[1],
        "display_name": row[2],
        "role": row[3],
    }


def authenticate_user(email: str, password: str) -> dict[str, Any]:
    """Authenticate credentials against `auth_users` with lockout enforcement."""
    try:
        clean_email = normalize_email(email)
    except ValueError:
        record_audit_event(
            actor=str(email or "unknown"),
            actor_role="anonymous",
            action="auth_login_failed",
            resource_type="session",
            resource_id="invalid_email",
            outcome="denied",
            details={"reason": "invalid_email_format"},
        )
        return {"authenticated": False, "error": "Invalid email or password."}

    rows = fetch_all(
        """
        SELECT user_id, email, display_name, role, password_hash,
               is_active, failed_attempts, locked_until
        FROM auth_users
        WHERE LOWER(email) = LOWER(%s)
        """,
        (clean_email,),
    )
    if not rows:
        record_audit_event(
            actor=clean_email,
            actor_role="anonymous",
            action="auth_login_failed",
            resource_type="session",
            resource_id=clean_email,
            outcome="denied",
            details={"reason": "unknown_user"},
        )
        return {"authenticated": False, "error": "Invalid email or password."}

    user = rows[0]
    now_utc = datetime.now(timezone.utc)

    if not user["is_active"]:
        record_audit_event(
            actor=clean_email,
            actor_role=user["role"],
            action="auth_login_failed",
            resource_type="session",
            resource_id=clean_email,
            outcome="denied",
            details={"reason": "inactive_account"},
        )
        return {"authenticated": False, "error": "Account is disabled. Contact an administrator."}

    locked_until = user.get("locked_until")
    if locked_until and locked_until > now_utc:
        record_audit_event(
            actor=clean_email,
            actor_role=user["role"],
            action="auth_login_locked",
            resource_type="session",
            resource_id=clean_email,
            outcome="blocked",
            details={"locked_until": str(locked_until)},
        )
        return {
            "authenticated": False,
            "error": "Account temporarily locked due to repeated failed attempts. Try again later.",
        }

    if not verify_password(password, user["password_hash"]):
        new_attempts = int(user.get("failed_attempts") or 0) + 1
        lock_ts = now_utc + timedelta(minutes=LOCKOUT_MINUTES) if new_attempts >= MAX_FAILED_ATTEMPTS else None
        execute(
            """
            UPDATE auth_users
            SET failed_attempts = %s,
                locked_until = %s,
                updated_at = NOW()
            WHERE user_id = %s
            """,
            (new_attempts, lock_ts, user["user_id"]),
        )
        record_audit_event(
            actor=clean_email,
            actor_role=user["role"],
            action="auth_login_failed",
            resource_type="session",
            resource_id=clean_email,
            outcome="blocked" if lock_ts else "denied",
            details={"failed_attempts": new_attempts, "locked": bool(lock_ts)},
        )
        if lock_ts:
            return {
                "authenticated": False,
                "error": f"Account locked for {LOCKOUT_MINUTES} minutes after {MAX_FAILED_ATTEMPTS} failed attempts.",
            }
        return {"authenticated": False, "error": "Invalid email or password."}

    execute(
        """
        UPDATE auth_users
        SET failed_attempts = 0,
            locked_until = NULL,
            last_login_at = NOW(),
            updated_at = NOW()
        WHERE user_id = %s
        """,
        (user["user_id"],),
    )
    expires_at = (now_utc + timedelta(minutes=SESSION_TTL_MINUTES)).isoformat()
    record_audit_event(
        actor=user["email"],
        actor_role=user["role"],
        action="auth_login_success",
        resource_type="session",
        resource_id=user["email"],
        outcome="success",
        details={"session_ttl_minutes": SESSION_TTL_MINUTES},
    )
    return {
        "authenticated": True,
        "user": {
            "user_id": user["user_id"],
            "email": user["email"],
            "display_name": user["display_name"],
            "role": user["role"],
        },
        "expires_at": expires_at,
    }


def has_permission(role: str, permission: str) -> bool:
    """Return True if `role` grants `permission`."""
    return permission in ROLE_PERMISSIONS.get(role or "", frozenset())


def require_permission(
    role: str,
    permission: str,
    actor: str = "anonymous",
    resource_type: str = "system",
    resource_id: Optional[str] = None,
) -> None:
    """Enforce RBAC permission and record denied attempts in `audit_events`."""
    if has_permission(role, permission):
        return
    record_audit_event(
        actor=actor,
        actor_role=role or "anonymous",
        action="rbac_denied",
        resource_type=resource_type,
        resource_id=resource_id,
        outcome="denied",
        details={"required_permission": permission},
    )
    raise PermissionError(
        f"Permission denied: role '{role}' lacks '{permission}' privilege."
    )


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Manage Celestia RBAC console users")
    sub = parser.add_subparsers(dest="command", required=True)

    cu = sub.add_parser("create-user", help="Create or update a console user")
    cu.add_argument("--email", required=True)
    cu.add_argument("--name", required=True)
    cu.add_argument("--role", choices=VALID_ROLES, default="operator")
    cu.add_argument("--password", default=None, help="Optional; prompts securely if omitted")

    args = parser.parse_args()
    if args.command == "create-user":
        pw = args.password or getpass.getpass("Password: ")
        user = create_or_update_user(args.email, args.name, args.role, pw, actor="cli-admin")
        print(f"Provisioned {user['role']} user: {user['email']}")


if __name__ == "__main__":
    _cli()
