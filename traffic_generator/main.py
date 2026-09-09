import os
import time
import requests
import numpy as np
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

CACHE_URL = os.getenv("CACHE_URL", "http://localhost:8000")
DISTRIBUTION = os.getenv("DISTRIBUTION", "zipf") # "uniform" o "zipf"
RATE = float(os.getenv("RATE", "10.0")) # solicitudes por segundo
TOTAL_REQUESTS = int(os.getenv("TOTAL_REQUESTS", "500"))
ZIPF_ALPHA = 1.5

TEAMS = ["Colo Colo", "U. de Chile", "U. Catolica", "Cobreloa", "Palestino", 
         "Union Espanola", "Audax Italiano", "O'Higgins", "Huachipato", "Everton"]
PERIODS = ["2024-08", "2024-09", "2024-10", "2024-11"]

# Generar universo de consultas posibles
QUERIES = []
# Q1: Próximos partidos
for t in TEAMS: QUERIES.append(("/api/q1", {"equipo": t}))
# Q2: Últimos partidos
for t in TEAMS: QUERIES.append(("/api/q2", {"equipo": t}))
# Q3: Historial
for i in range(len(TEAMS)):
    for j in range(i+1, len(TEAMS)):
        QUERIES.append(("/api/q3", {"equipo1": TEAMS[i], "equipo2": TEAMS[j]}))
# Q4: Periodos
for p in PERIODS: QUERIES.append(("/api/q4", {"periodo": p}))
# Q5: Tabla de posiciones
QUERIES.append(("/api/q5", {}))

N_QUERIES = len(QUERIES)

def get_next_query_index(dist: str):
    if dist == "uniform":
        return np.random.randint(0, N_QUERIES)
    elif dist == "zipf":
        # numpy.random.zipf genera valores >= 1
        # Hacemos un muestreo con rechazo o módulo para mapear al tamaño de nuestro universo
        while True:
            idx = np.random.zipf(ZIPF_ALPHA) - 1
            if idx < N_QUERIES:
                return idx
    return 0

def run():
    logger.info(f"Iniciando Generador de Tráfico.")
    logger.info(f"URL Caché: {CACHE_URL}")
    logger.info(f"Distribución: {DISTRIBUTION}")
    logger.info(f"Tasa (req/s): {RATE}")
    logger.info(f"Total Requests: {TOTAL_REQUESTS}")
    logger.info(f"Universo de Consultas: {N_QUERIES}")
    
    sleep_time = 1.0 / RATE
    
    for i in range(TOTAL_REQUESTS):
        idx = get_next_query_index(DISTRIBUTION)
        endpoint, params = QUERIES[idx]
        
        url = f"{CACHE_URL}{endpoint}"
        try:
            start = time.time()
            resp = requests.get(url, params=params, timeout=15)
            latency = time.time() - start
            logger.info(f"[{i+1}/{TOTAL_REQUESTS}] {endpoint} {params} -> Status: {resp.status_code} | Latency: {latency:.3f}s")
        except Exception as e:
            logger.error(f"[{i+1}/{TOTAL_REQUESTS}] Fallo en {endpoint} {params}: {e}")
            
        time.sleep(sleep_time)
        
    logger.info("Generación de tráfico finalizada.")

if __name__ == "__main__":
    run()
