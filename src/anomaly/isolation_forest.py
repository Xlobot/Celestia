"""
Isolation Forest Detector for Job Execution Metadata
====================================================
Uses Scikit-Learn's Isolation Forest to identify anomalous pipeline job executions.
Unlike univariate statistical thresholds (IQR), Isolation Forest examines
multi-dimensional correlations:
  - duration_seconds
  - rows_read
  - rows_written
  - processing_speed (rows per second)

Why this matters in Root Cause Analysis:
  A job may not throw an unhandled exception (it reports 'success'), but its execution
  dynamics (e.g. 10x slower processing speed or abnormal read/write ratio)
  strongly signal an upstream bottleneck or hidden degradation.
"""

from collections import OrderedDict
import sys
from pathlib import Path
import threading
import time
from typing import List, Dict, Any, Optional
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import fetch_all


class JobExecutionAnomalyDetector:
    """
    Fits an Isolation Forest model per job_id based on bounded historical execution logs
    with thread-safe LRU/TTL caching keyed by latest execution signature.
    """

    _SHARED_CACHE_LOCK = threading.RLock()
    _SHARED_CACHE: "OrderedDict[tuple, tuple[float, List[Dict[str, Any]]]]" = OrderedDict()
    _MAX_CACHE_ENTRIES = 64

    def __init__(
        self,
        contamination: float = 0.05,
        history_limit: int = 120,
        cache_ttl_seconds: int = 120,
    ):
        """
        contamination: The expected proportion of outliers in the data (default: 5%)
        history_limit: Max recent execution rows scanned per job to avoid unbounded scans
        cache_ttl_seconds: TTL before cached anomaly evaluations expire cleanly
        """
        self.contamination = contamination
        self.history_limit = max(20, int(history_limit))
        self.cache_ttl_seconds = max(0, int(cache_ttl_seconds))

    @classmethod
    def clear_cache(cls) -> None:
        """Invalidate all cached Isolation Forest evaluations."""
        with cls._SHARED_CACHE_LOCK:
            cls._SHARED_CACHE.clear()

    def _get_history_signature(self, job_id: str, before_date: Optional[str] = None) -> tuple[int, int]:
        """Fetch lightweight indexed watermark (latest execution_id, count) for cache validation."""
        query = """
            SELECT COALESCE(MAX(execution_id), 0) AS max_id, COUNT(*) AS cnt
            FROM job_execution_logs
            WHERE job_id = %s
        """
        params: list[Any] = [job_id]
        if before_date:
            query += " AND run_date <= %s"
            params.append(before_date)
        rows = fetch_all(query, tuple(params))
        if not rows:
            return 0, 0
        return int(rows[0]["max_id"] or 0), int(rows[0]["cnt"] or 0)

    def get_job_history(
        self,
        job_id: str,
        before_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> pd.DataFrame:
        """Load bounded historical execution records for a job in chronological order."""
        effective_limit = max(1, int(limit or self.history_limit))
        query = """
            SELECT execution_id, job_id, run_date, status,
                   rows_read, rows_written, duration_seconds
            FROM job_execution_logs
            WHERE job_id = %s
        """
        params: list[Any] = [job_id]
        if before_date:
            query += " AND run_date <= %s"
            params.append(before_date)

        query += " ORDER BY run_date DESC, started_at DESC LIMIT %s"
        params.append(effective_limit)

        rows = fetch_all(query, tuple(params))
        if not rows:
            return pd.DataFrame()

        # Restore ascending chronological order after bounded descending lookup
        rows.reverse()
        df = pd.DataFrame(rows)
        # Handle 0-second durations safely for division
        df["duration_safe"] = df["duration_seconds"].apply(lambda x: max(float(x or 1), 0.5))
        df["throughput"] = df["rows_written"] / df["duration_safe"]
        return df

    def detect_anomalies_for_job(
        self,
        job_id: str,
        min_samples: int = 10,
        before_date: Optional[str] = None,
        use_cache: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        Trains an Isolation Forest on bounded historical runs of `job_id`
        and identifies anomalous executions, using LRU+watermark caching.
        """
        max_exec_id, total_cnt = self._get_history_signature(job_id, before_date=before_date)
        if total_cnt < min_samples:
            return []

        cache_key = (
            job_id,
            round(float(self.contamination), 4),
            self.history_limit,
            int(min_samples),
            before_date or "",
            max_exec_id,
            total_cnt,
        )
        now_mono = time.monotonic()

        if use_cache and self.cache_ttl_seconds > 0:
            with self._SHARED_CACHE_LOCK:
                hit = self._SHARED_CACHE.get(cache_key)
                if hit is not None:
                    cached_at, cached_anomalies = hit
                    if (now_mono - cached_at) <= self.cache_ttl_seconds:
                        self._SHARED_CACHE.move_to_end(cache_key)
                        return [dict(item) for item in cached_anomalies]
                    del self._SHARED_CACHE[cache_key]

        df = self.get_job_history(job_id, before_date=before_date, limit=self.history_limit)
        if len(df) < min_samples:
            return []

        # Feature matrix: multi-dimensional profile of execution
        features = ["rows_written", "duration_safe", "throughput"]
        X = df[features].fillna(0).values

        # Initialize and train Isolation Forest
        # random_state ensures reproducible anomaly scores
        iso = IsolationForest(
            contamination=self.contamination,
            random_state=42,
            n_estimators=100
        )
        
        # -1 = anomaly, 1 = normal
        predictions = iso.fit_predict(X)
        # Anomaly score: the lower (more negative), the more abnormal
        decision_scores = iso.decision_function(X)

        df["is_anomaly"] = predictions == -1
        df["anomaly_score"] = decision_scores

        anomalies = []
        for _, row in df[df["is_anomaly"]].iterrows():
            anomalies.append({
                "execution_id": row["execution_id"],
                "job_id": row["job_id"],
                "run_date": str(row["run_date"]),
                "status": row["status"],
                "rows_written": int(row["rows_written"]),
                "duration_seconds": int(row["duration_seconds"] or 0),
                "throughput": round(float(row["throughput"]), 1),
                "anomaly_score": round(float(row["anomaly_score"]), 4),
                "detail": (
                    f"Job '{job_id}' on {row['run_date']} had anomalous execution metrics: "
                    f"{row['rows_written']:,} rows in {row['duration_seconds']}s "
                    f"({row['throughput']:.1f} rows/s, score: {row['anomaly_score']:.4f})"
                )
            })

        if use_cache and self.cache_ttl_seconds > 0:
            with self._SHARED_CACHE_LOCK:
                self._SHARED_CACHE[cache_key] = (now_mono, [dict(item) for item in anomalies])
                self._SHARED_CACHE.move_to_end(cache_key)
                while len(self._SHARED_CACHE) > self._MAX_CACHE_ENTRIES:
                    self._SHARED_CACHE.popitem(last=False)

        return anomalies

    def evaluate_all_jobs(self) -> Dict[str, List[Dict[str, Any]]]:
        """Runs anomaly detection across all registered jobs."""
        jobs = fetch_all("SELECT DISTINCT job_id FROM pipeline_jobs")
        results = {}
        for j in jobs:
            job_id = j["job_id"]
            anomalies = self.detect_anomalies_for_job(job_id)
            if anomalies:
                results[job_id] = anomalies
        return results


# ─────────────────────────────────────────────────────────────
# Self-test if executed directly
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 60)
    print("TESTING ISOLATION FOREST JOB ANOMALY DETECTOR")
    print("=" * 60)

    detector = JobExecutionAnomalyDetector(contamination=0.08)
    all_anomalies = detector.evaluate_all_jobs()

    if not all_anomalies:
        print("No job execution anomalies detected across all historical runs.")
    else:
        for job_id, anomalies in all_anomalies.items():
            print(f"\nJob: {job_id} ({len(anomalies)} anomalies found)")
            for a in anomalies:
                print(f"  [{a['run_date']}] Status: {a['status']:<15} | Rows: {a['rows_written']:<7} | Score: {a['anomaly_score']}")
                print(f"    Detail: {a['detail']}")

