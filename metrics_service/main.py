from fastapi import FastAPI
from pydantic import BaseModel
import pandas as pd
import numpy as np
import os
import redis
import logging

app = FastAPI(title="Metrics Service - All you can Cache")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

# Almacenamiento en memoria para las métricas durante el experimento
events = []

class MetricEvent(BaseModel):
    event_type: str
    query_type: str
    latency_ms: float
    timestamp: float

@app.post("/api/metrics")
def record_metric(event: MetricEvent):
    events.append(event.model_dump())
    return {"status": "ok"}

@app.get("/api/stats")
def get_stats():
    """Calcula y retorna las métricas agregadas requeridas en la rúbrica."""
    if not events:
        return {"message": "No hay métricas registradas aún."}
    
    df = pd.DataFrame(events)
    
    total_requests = len(df)
    hits = len(df[df['event_type'] == 'hit'])
    misses = len(df[df['event_type'] == 'miss'])
    
    hit_rate = hits / total_requests if total_requests > 0 else 0
    miss_rate = misses / total_requests if total_requests > 0 else 0
    
    latencies = df['latency_ms']
    p50 = np.percentile(latencies, 50)
    p95 = np.percentile(latencies, 95)
    
    # Throughput
    min_ts = df['timestamp'].min()
    max_ts = df['timestamp'].max()
    duration = max_ts - min_ts
    throughput = total_requests / duration if duration > 0 else 0
    
    # Evictions (Consultando directamente al Redis)
    evictions = 0
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        info = r.info('stats')
        evictions = info.get('evicted_keys', 0)
    except Exception as e:
        logger.error(f"Error consultando evictions en Redis: {e}")
        evictions = -1
        
    return {
        "total_requests": total_requests,
        "hits": hits,
        "misses": misses,
        "hit_rate": round(hit_rate, 4),
        "miss_rate": round(miss_rate, 4),
        "throughput_req_per_sec": round(throughput, 2),
        "latency_p50_ms": round(p50, 2),
        "latency_p95_ms": round(p95, 2),
        "evictions_total": evictions
    }

@app.get("/api/export")
def export_csv():
    """Exporta los datos crudos a CSV para armar los gráficos del informe."""
    if not events:
         return {"message": "No hay datos para exportar."}
    df = pd.DataFrame(events)
    path = "/app/metrics_export.csv"
    df.to_csv(path, index=False)
    return {"status": "exported", "path": path, "message": "Archivo exportado dentro del contenedor en /app/metrics_export.csv"}
