"""Read-only API over the gold Delta tables (no Spark needed to serve requests)."""
from datetime import datetime

from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

app = FastAPI(title="LogMind AI")


class Metric(BaseModel):
    start: datetime
    end: datetime
    service: str
    logs: int
    errors: int
    avg_latency_ms: float
    error_rate: float


def read(name):
    try:
        rows = DeltaTable(f"data/{name}").to_pyarrow_table().to_pylist()
    except TableNotFoundError:
        raise HTTPException(503, f"{name} table is not ready yet")
    return sorted(rows, key=lambda r: r["start"], reverse=True)


@app.get("/services/health", response_model=list[Metric])
def services_health():
    """Latest completed window for each service."""
    latest = {}
    for row in read("gold_metrics"):
        latest.setdefault(row["service"], row)
    return list(latest.values())


@app.get("/alerts", response_model=list[Metric])
def alerts(service: str | None = None, limit: int = Query(20, ge=1, le=100)):
    rows = read("alerts")
    if service:
        rows = [r for r in rows if r["service"] == service]
    return rows[:limit]
