from fastapi import FastAPI, Request, HTTPException
from pydantic import BaseModel, Field
from typing import Dict, Any, Optional, List
from datetime import datetime, timezone
import os, json
from fastapi.responses import StreamingResponse, HTMLResponse
import csv
import io
from html import escape

app = FastAPI(title="Horta API", version="1.0.0")

# Onde salvar os dados (na VM você pode mudar para /var/lib/horta-api)
DATA_DIR = os.getenv("DATA_DIR", "./data")
os.makedirs(DATA_DIR, exist_ok=True)

# Limite simples de payload (para evitar abuso acidental)
MAX_BYTES = int(os.getenv("MAX_BYTES", "4096"))  # 4 KB

class Ingest(BaseModel):
    device_id: str = Field(..., examples=["esp32-horta-01"])
    ts: int = Field(..., description="Epoch seconds", examples=[1737130000])
    seq: int = Field(..., ge=0, examples=[123])
    data: Dict[str, Any] = Field(..., description="Leituras (temp, hum, ldr_raw, etc.)")
    meta: Optional[Dict[str, Any]] = Field(default=None)

@app.middleware("http")
async def body_size_limit(request: Request, call_next):
    # content-length pode vir vazio (chunked). Então só bloqueamos quando presente.
    cl = request.headers.get("content-length")
    if cl and int(cl) > MAX_BYTES:
        raise HTTPException(status_code=413, detail="payload too large")
    return await call_next(request)

def _day_path(day_utc: str) -> str:
    return os.path.join(DATA_DIR, f"ingest_{day_utc}.jsonl")

@app.get("/health")
def health():
    return {"ok": True}

@app.post("/ingest")
def ingest(payload: Ingest):
    # Se quiser, você pode sobrescrever ts com o horário do servidor (mais confiável):
    # server_ts = int(datetime.now(timezone.utc).timestamp())

    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    path = _day_path(day)

    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload.dict(), ensure_ascii=False) + "\n")

    return {"ok": True}

@app.get("/latest", response_model=Optional[Ingest])
def latest(device_id: Optional[str] = None):
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    path = _day_path(day)
    if not os.path.exists(path):
        return None

    # Lê de trás pra frente (simples e eficiente o suficiente pro seu volume)
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        if size == 0:
            return None

        # lê os últimos ~8KB procurando a última linha
        read_size = min(8192, size)
        f.seek(-read_size, os.SEEK_END)
        chunk = f.read().decode("utf-8", errors="ignore")

    lines = [ln for ln in chunk.splitlines() if ln.strip()]
    for ln in reversed(lines):
        obj = json.loads(ln)
        if (device_id is None) or (obj.get("device_id") == device_id):
            return obj
    return None

@app.get("/readings", response_model=List[Ingest])
def readings(limit: int = 50, device_id: Optional[str] = None, day_utc: Optional[str] = None):
    limit = max(1, min(limit, 500))
    day = day_utc or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    path = _day_path(day)
    if not os.path.exists(path):
        return []

    out = []
    with open(path, "r", encoding="utf-8") as f:
        for ln in f:
            if not ln.strip():
                continue
            obj = json.loads(ln)
            if (device_id is None) or (obj.get("device_id") == device_id):
                out.append(obj)

    return out[-limit:]

def _iter_records(day: str):
    path = _day_path(day)
    if not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            out.append(json.loads(ln))
    return out

def _flatten(prefix: str, obj: dict, out: dict):
    for k, v in obj.items():
        key = f"{prefix}{k}"
        if isinstance(v, dict):
            _flatten(key + ".", v, out)
        else:
            out[key] = v

@app.get("/csv")
def download_csv(
    day_utc: Optional[str] = None,
    device_id: Optional[str] = None
):
    day = day_utc or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    records = _iter_records(day)

    if device_id:
        records = [r for r in records if r.get("device_id") == device_id]

    # Achata chaves pra colunas
    flat_rows = []
    fieldnames = set()

    for r in records:
        row = {}
        # campos de topo
        for k in ["device_id", "ts", "seq"]:
            if k in r:
                row[k] = r.get(k)
        # data.*
        if isinstance(r.get("data"), dict):
            _flatten("data.", r["data"], row)
        # meta.*
        if isinstance(r.get("meta"), dict):
            _flatten("meta.", r["meta"], row)

        flat_rows.append(row)
        fieldnames.update(row.keys())

    fieldnames = sorted(fieldnames)  # ordem estável

    def generate():
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in flat_rows:
            writer.writerow(row)
        yield buf.getvalue()

    filename = f"horta_{day}.csv"
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    return StreamingResponse(generate(), media_type="text/csv; charset=utf-8", headers=headers)

@app.get("/view", response_class=HTMLResponse)
def view(day_utc: Optional[str] = None, device_id: Optional[str] = None, limit: int = 50):
    day = day_utc or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    records = _iter_records(day)

    if device_id:
        records = [r for r in records if r.get("device_id") == device_id]

    records = records[-max(1, min(limit, 500)):]  # 1..500

    rows_html = []
    for r in reversed(records):
        rows_html.append(
            "<tr>"
            f"<td>{escape(str(r.get('device_id','')))}</td>"
            f"<td>{escape(str(r.get('ts','')))}</td>"
            f"<td>{escape(str(r.get('seq','')))}</td>"
            f"<td><pre style='margin:0'>{escape(json.dumps(r.get('data',{}), ensure_ascii=False, indent=2))}</pre></td>"
            "</tr>"
        )

    html = f"""
    <html>
      <head>
        <meta charset="utf-8"/>
        <title>Horta - Leituras</title>
        <style>
          body {{ font-family: sans-serif; padding: 16px; }}
          table {{ border-collapse: collapse; width: 100%; }}
          th, td {{ border: 1px solid #ddd; padding: 8px; vertical-align: top; }}
          th {{ background: #f5f5f5; }}
          pre {{ white-space: pre-wrap; }}
        </style>
      </head>
      <body>
        <h2>Leituras - {escape(day)} {("(device_id=" + escape(device_id) + ")") if device_id else ""}</h2>
        <p>
          <a href="/docs">Swagger</a> •
          <a href="/csv?day_utc={escape(day)}{("&device_id=" + escape(device_id)) if device_id else ""}">Baixar CSV</a>
        </p>
        <table>
          <thead>
            <tr>
              <th>device_id</th>
              <th>ts</th>
              <th>seq</th>
              <th>data</th>
            </tr>
          </thead>
          <tbody>
            {''.join(rows_html) if rows_html else '<tr><td colspan="4">Sem dados</td></tr>'}
          </tbody>
        </table>
      </body>
    </html>
    """
    return HTMLResponse(html)
