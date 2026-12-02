"""
Secret Redaction & Input Validation Utilities
=============================================
Redacts database DSNs, API tokens, and password strings before persistence
or outbound LLM calls, and validates user/actor identifiers.
"""

import re
from typing import Any

_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")

_SECRET_PATTERNS = [
    # postgresql://user:password@host -> postgresql://***:***@host
    (re.compile(r"(postgres(?:ql)?(?:\+[a-z0-9_]+)?://)([^:\s/@]+):([^@\s]+)@", re.IGNORECASE), r"\1***:***@"),
    # Bearer tokens
    (re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE), r"\1[REDACTED]"),
    # Key=value secrets in logs/queries
    (
        re.compile(r"((?:password|passwd|pwd|secret|api_key|apikey|token|access_token)\s*[=:]\s*)([^\s,;'\"]+)", re.IGNORECASE),
        r"\1[REDACTED]",
    ),
    # OpenAI / Gemini API key prefixes
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{12,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bAIza[A-Za-z0-9_\-]{16,}\b"), "[REDACTED_API_KEY]"),
]


def redact_sensitive_text(text: str | None) -> str:
    """Scrub credentials, tokens, and API keys from arbitrary log or error strings."""
    if not text:
        return ""
    cleaned = str(text)
    for pattern, replacement in _SECRET_PATTERNS:
        cleaned = pattern.sub(replacement, cleaned)
    return cleaned


def sanitize_details(value: Any) -> Any:
    """Recursively sanitize nested dicts/lists so audit logs never persist raw secrets."""
    if isinstance(value, str):
        return redact_sensitive_text(value)
    if isinstance(value, dict):
        sanitized = {}
        for k, v in value.items():
            key_lower = str(k).lower()
            if any(tok in key_lower for tok in ("password", "secret", "token", "api_key")):
                sanitized[k] = "[REDACTED]"
            else:
                sanitized[k] = sanitize_details(v)
        return sanitized
    if isinstance(value, (list, tuple)):
        return [sanitize_details(item) for item in value]
    return value


def normalize_email(email: str) -> str:
    """Validate and normalize an operator email address cleanly."""
    cleaned = (email or "").strip().lower()
    if not cleaned or len(cleaned) > 200 or any(ord(ch) < 32 for ch in cleaned):
        raise ValueError("Invalid email identifier.")
    if not _EMAIL_RE.match(cleaned):
        raise ValueError("Email must be a valid address (for example: engineer@company.com).")
    return cleaned
