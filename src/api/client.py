"""
HTTP Control-Plane Client for Celestia Dashboard
================================================
Allows the Streamlit frontend to run completely decoupled from PostgreSQL and
recovery worker execution by talking exclusively to FastAPI over HTTP.
"""

from typing import Any, Optional
import requests


class APIError(RuntimeError):
    """Raised when the FastAPI control plane rejects or fails a request."""

    def __init__(self, status_code: int, detail: Any):
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"API error ({status_code}): {detail}")


class CelestiaAPIClient:
    """Stateless HTTP wrapper against the Celestia FastAPI control plane."""

    def __init__(self, base_url: str, token: Optional[str] = None, timeout: float = 15.0):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[dict[str, Any]] = None,
        json_body: Optional[dict[str, Any]] = None,
    ) -> Any:
        url = f"{self.base_url}{path}"
        resp = requests.request(
            method,
            url,
            headers=self._headers(),
            params=params,
            json=json_body,
            timeout=self.timeout,
        )
        try:
            payload = resp.json() if resp.content else {}
        except ValueError:
            payload = {"detail": resp.text}

        if resp.status_code >= 400:
            raise APIError(resp.status_code, payload.get("detail", payload))
        return payload

    def auth_status(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/auth/status")

    def initialize_admin(self, email: str, display_name: str, password: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/auth/initialize",
            json_body={"email": email, "display_name": display_name, "password": password},
        )

    def login(self, email: str, password: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/auth/login",
            json_body={"email": email, "password": password},
        )

    def get_kpis(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/kpis")

    def list_incidents(self, status_filter: str = "active", limit: int = 50) -> list[dict[str, Any]]:
        return self._request(
            "GET",
            "/api/v1/incidents",
            params={"status_filter": status_filter, "limit": limit},
        ).get("items", [])

    def get_recovery_plan(self, incident_id: int) -> dict[str, Any]:
        return self._request("GET", f"/api/v1/incidents/{incident_id}/plan")

    def generate_briefing(self, incident_id: int) -> dict[str, Any]:
        return self._request("POST", f"/api/v1/incidents/{incident_id}/briefing")

    def enqueue_recovery(self, incident_id: int, force: bool = False, reason: Optional[str] = None) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/v1/incidents/{incident_id}/recover",
            json_body={"force": force, "reason": reason},
        )

    def list_tasks(self, incident_id: Optional[int] = None, limit: int = 25) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit}
        if incident_id is not None:
            params["incident_id"] = incident_id
        return self._request("GET", "/api/v1/tasks", params=params).get("items", [])

    def get_lineage(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/lineage")

    def refresh_lineage(self) -> dict[str, Any]:
        return self._request("POST", "/api/v1/lineage/refresh")

    def get_logs(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._request("GET", "/api/v1/logs", params={"limit": limit}).get("items", [])

    def get_audit(self, limit: int = 50) -> dict[str, Any]:
        return self._request("GET", "/api/v1/audit", params={"limit": limit})

    def run_simulator(self, run_date: str, scenario: str, run_monitoring_checks: bool = True) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/simulator/run",
            json_body={
                "run_date": run_date,
                "scenario": scenario,
                "run_monitoring_checks": run_monitoring_checks,
            },
        )
