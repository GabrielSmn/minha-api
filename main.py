from fastapi import FastAPI
from datetime import datetime

app = FastAPI(title="Minha API na Oracle")

@app.get("/")
def home():
    return {"ok": True, "msg": "API no ar", "utc": datetime.utcnow().isoformat()}

@app.get("/health")
def health():
    return {"status": "healthy"}
