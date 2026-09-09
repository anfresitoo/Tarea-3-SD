from fastapi import FastAPI, Query, BackgroundTasks
import redis
import requests
import os
import json
import time
import logging

app = FastAPI(title="Cache Service - All you can Cache")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuración mediante variables de entorno
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
SCRAPER_URL = os.getenv("SCRAPER_URL", "http://localhost:8001")
METRICS_URL = os.getenv("METRICS_URL", "http://localhost:8002")
TTL = int(os.getenv("CACHE_TTL", 60)) # TTL por defecto configurable

# Inicializar conexión a Redis
try:
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    redis_client.ping()
    logger.info("Conectado a Redis exitosamente.")
except Exception as e:
    logger.error(f"Error conectando a Redis: {e}")
    redis_client = None

def send_metric(event_type: str, query_type: str, latency: float):
    """Envía la métrica de forma asíncrona al servicio de métricas"""
    payload = {
        "event_type": event_type,  # "hit" o "miss"
        "query_type": query_type,
        "latency_ms": latency * 1000,
        "timestamp": time.time()
    }
    try:
        # Enviamos por POST al servicio de métricas
        requests.post(f"{METRICS_URL}/api/metrics", json=payload, timeout=2)
    except Exception as e:
        logger.error(f"Error enviando métrica a {METRICS_URL}: {e}")

async def process_query(query_type: str, params: dict, background_tasks: BackgroundTasks):
    start_time = time.time()
    
    # 1. Generar la clave única para la caché
    query_string = "&".join([f"{k}={v}" for k, v in sorted(params.items())])
    cache_key = f"{query_type}:{query_string}"
    
    # 2. Evaluar Caché
    if redis_client:
        cached_data = redis_client.get(cache_key)
        if cached_data:
            # CACHE HIT
            latency = time.time() - start_time
            logger.info(f"CACHE HIT -> {cache_key}")
            background_tasks.add_task(send_metric, "hit", query_type, latency)
            return json.loads(cached_data)
            
    # CACHE MISS
    logger.info(f"CACHE MISS -> {cache_key}. Delegando al Scraper...")
    
    # 3. Delegar al Scraper si no existe
    try:
        scraper_resp = requests.get(f"{SCRAPER_URL}/api/{query_type}", params=params, timeout=10)
        scraper_resp.raise_for_status()
        data = scraper_resp.json()
    except Exception as e:
        logger.error(f"Falla al contactar Scraper: {e}")
        data = {"status": "error", "message": "Scraper no disponible", "data": []}
        
    latency = time.time() - start_time
    background_tasks.add_task(send_metric, "miss", query_type, latency)
    
    # 4. Almacenar temporalmente en caché (si el request fue exitoso)
    if redis_client and data.get("status") == "success":
        redis_client.set(cache_key, json.dumps(data), ex=TTL)
        
    return data

@app.get("/api/q1")
async def q1(background_tasks: BackgroundTasks, equipo: str = Query(...)):
    return await process_query("q1", {"equipo": equipo}, background_tasks)

@app.get("/api/q2")
async def q2(background_tasks: BackgroundTasks, equipo: str = Query(...)):
    return await process_query("q2", {"equipo": equipo}, background_tasks)

@app.get("/api/q3")
async def q3(background_tasks: BackgroundTasks, equipo1: str = Query(...), equipo2: str = Query(...)):
    return await process_query("q3", {"equipo1": equipo1, "equipo2": equipo2}, background_tasks)

@app.get("/api/q4")
async def q4(background_tasks: BackgroundTasks, periodo: str = Query(...)):
    return await process_query("q4", {"periodo": periodo}, background_tasks)

@app.get("/api/q5")
async def q5(background_tasks: BackgroundTasks):
    return await process_query("q5", {}, background_tasks)
