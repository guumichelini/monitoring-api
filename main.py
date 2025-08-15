from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
from datetime import datetime, date
from typing import Optional
import os, psycopg
from dotenv import load_dotenv

load_dotenv()
DB_DSN = os.getenv("DB_DSN")
API_KEYS = set((os.getenv("INGEST_API_KEYS") or "").split(","))  # ex: abc123

app = FastAPI(title="Monitoring Ingest API")

def conn():
    if not DB_DSN:
        raise RuntimeError("DB_DSN não configurado")
    return psycopg.connect(DB_DSN, autocommit=True)

# -------- rotas simples --------
@app.get("/health")
def health():
    return {"ok": True}

@app.get("/db/ping")
def db_ping():
    with conn() as c, c.cursor() as cur:
        cur.execute("select now()")
        (now_val,) = cur.fetchone()
    return {"db_ok": True, "now": str(now_val)}

# -------- modelos de payload (compatível com Python 3.9) --------
class Heartbeat(BaseModel):
    instance_id: str
    status: str                         # ONLINE/WARNING/OFFLINE
    response_ms: Optional[int] = None   # <-- Optional ao invés de int | None

class RunEvt(BaseModel):
    instance_id: str
    workflow_uuid: Optional[str] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    success: bool
    error_message: Optional[str] = None
    messages_processed: Optional[int] = 0

def assert_key(x_api_key: Optional[str]):
    if not x_api_key or x_api_key not in API_KEYS:
        raise HTTPException(status_code=401, detail="unauthorized")

# -------- ingest: heartbeat --------
@app.post("/ingest/heartbeat")
def ingest_heartbeat(p: Heartbeat, x_api_key: Optional[str] = Header(None)):
    assert_key(x_api_key)
    with conn() as c, c.cursor() as cur:
        cur.execute(
            "insert into heartbeats(instance_id,status,response_ms) values(%s,%s,%s)",
            (p.instance_id, p.status, p.response_ms),
        )
        cur.execute(
            "update instances set status=%s, response_ms=%s, last_check=now() where id=%s",
            (p.status, p.response_ms, p.instance_id),
        )
    return {"ok": True}

# -------- ingest: run --------
@app.post("/ingest/run")
def ingest_run(p: RunEvt, x_api_key: Optional[str] = Header(None)):
    assert_key(x_api_key)
    started = p.started_at or datetime.utcnow()
    finished = p.finished_at or datetime.utcnow()

    with conn() as c, c.cursor() as cur:
        wf_id = None
        if p.workflow_uuid:
            cur.execute(
                "select id from workflows where instance_id=%s and workflow_id=%s limit 1",
                (p.instance_id, str(p.workflow_uuid)),
            )
            row = cur.fetchone()
            wf_id = row[0] if row else None

        cur.execute("""
            insert into runs(instance_id,workflow_id,started_at,finished_at,success,error_message,messages_processed)
            values(%s,%s,%s,%s,%s,%s,%s)
        """, (p.instance_id, wf_id, started, finished, p.success, p.error_message, p.messages_processed or 0))

        day = date.today()
        cur.execute("select count(*) from runs where instance_id=%s and started_at::date=%s", (p.instance_id, day))
        total = cur.fetchone()[0]
        cur.execute("select count(*) from runs where instance_id=%s and started_at::date=%s and success=true",
                    (p.instance_id, day))
        ok = cur.fetchone()[0]
        success_rate = 100 if total == 0 else round((ok/total)*100)

        cur.execute("""
            insert into kpis_daily(day,instance_id,executions,messages,success_rate)
            values(%s,%s,%s,%s,%s)
            on conflict (day,instance_id)
            do update set
              executions = kpis_daily.executions + excluded.executions,
              messages   = kpis_daily.messages   + excluded.messages,
              success_rate = %s
        """, (day, p.instance_id, 1, p.messages_processed or 0, success_rate, success_rate))

    return {"ok": True}
