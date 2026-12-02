"""
Scraper Service - Tarea 2: Procesamiento Distribuido de Datos
Servicio de recolección de datos de partidos de fútbol chileno desde Soccerway.
Almacena los datos en MongoDB con deduplicación automática.
"""

from fastapi import FastAPI, Query, HTTPException, Body
from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError
import os
import logging
import time

from scraper import scrape_all, scrape_temporada, TEMPORADAS
from seed_data import generar_dataset_completo

app = FastAPI(title="Scraper Service - Tarea 2 Procesamiento Distribuido")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuración MongoDB
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "futbol_chileno")

# Conexión a MongoDB
mongo_client = None
db = None


def get_db():
    """Obtiene la conexión a MongoDB, creándola si no existe."""
    global mongo_client, db
    if db is None:
        mongo_client = MongoClient(MONGO_URI)
        db = mongo_client[MONGO_DB]
        logger.info(f"Conectado a MongoDB: {MONGO_URI}/{MONGO_DB}")
    return db


# =====================================================
# Endpoints Tarea 2 - Recolección y Almacenamiento
# =====================================================

@app.get("/api/scrape")
def scrape_datos(temporada: str = Query(None, description="Temporada específica (ej: 2024). Si no se indica, scrapea todas.")):
    """
    Ejecuta el scraping de partidos desde Soccerway.
    Retorna los datos sin almacenarlos en MongoDB.
    """
    if temporada:
        # Buscar la URL de la temporada
        urls = [(t, u) for t, u in TEMPORADAS if t == temporada]
        if not urls:
            raise HTTPException(status_code=404, detail=f"Temporada {temporada} no configurada")
        partidos = []
        for t, u in urls:
            partidos.extend(scrape_temporada(t, u))
    else:
        partidos = scrape_all()

    return {
        "status": "success",
        "total_recolectados": len(partidos),
        "data": partidos
    }


@app.post("/api/scrape_and_store")
def scrape_and_store(use_seed: bool = Query(False, description="Usar datos de respaldo en vez de scraping real")):
    """
    Ejecuta el scraping y almacena los resultados en MongoDB.
    Si use_seed=True, usa datos generados como respaldo.
    Retorna estadísticas de la ingesta.
    """
    start_time = time.time()

    # Obtener datos
    if use_seed:
        logger.info("Usando datos de respaldo (seed data)...")
        partidos = generar_dataset_completo(min_partidos=1200)
    else:
        logger.info("Iniciando scraping desde Soccerway...")
        partidos = scrape_all()

    scrape_time = time.time() - start_time
    total_recolectados = len(partidos)

    if not partidos:
        return {
            "status": "warning",
            "message": "No se obtuvieron partidos. Intente con use_seed=true",
            "total_recolectados": 0
        }

    # Almacenar en MongoDB con deduplicación
    store_start = time.time()
    result = store_partidos(partidos)
    store_time = time.time() - store_start

    return {
        "status": "success",
        "total_recolectados": total_recolectados,
        "insertados": result["insertados"],
        "duplicados_omitidos": result["duplicados"],
        "descartados_por_error": result["errores"],
        "tiempo_scraping_s": round(scrape_time, 2),
        "tiempo_almacenamiento_s": round(store_time, 2),
        "tiempo_promedio_por_doc_ms": round((store_time / max(total_recolectados, 1)) * 1000, 2)
    }


@app.post("/api/store")
def store_datos_directos(partidos: list = Body(...)):
    """Almacena una lista de partidos directamente en MongoDB."""
    result = store_partidos(partidos)
    return {"status": "success", **result}


@app.get("/api/stats")
def get_stats():
    """Retorna estadísticas de la colección de partidos en MongoDB."""
    database = get_db()
    collection = database["partidos"]

    total = collection.count_documents({})
    finalizados = collection.count_documents({"estado": "FT"})
    pendientes = collection.count_documents({"estado": "Pendiente"})
    suspendidos = collection.count_documents({"estado": "Suspendido"})

    # Temporadas disponibles
    temporadas = collection.distinct("temporada")

    # Equipos únicos
    equipos_local = set(collection.distinct("equipo_local"))
    equipos_visitante = set(collection.distinct("equipo_visitante"))
    equipos = equipos_local | equipos_visitante

    return {
        "total_partidos": total,
        "finalizados": finalizados,
        "pendientes": pendientes,
        "suspendidos": suspendidos,
        "temporadas": sorted(temporadas),
        "total_equipos": len(equipos),
        "equipos": sorted(list(equipos))
    }


@app.get("/api/partidos")
def get_partidos(
    temporada: str = Query(None),
    equipo: str = Query(None),
    estado: str = Query(None),
    limit: int = Query(100, le=5000)
):
    """Consulta partidos almacenados en MongoDB con filtros opcionales."""
    database = get_db()
    collection = database["partidos"]

    filtro = {}
    if temporada:
        filtro["temporada"] = temporada
    if equipo:
        filtro["$or"] = [{"equipo_local": equipo}, {"equipo_visitante": equipo}]
    if estado:
        filtro["estado"] = estado

    cursor = collection.find(filtro, {"_id": 0}).limit(limit)
    partidos = list(cursor)

    return {
        "status": "success",
        "total": len(partidos),
        "data": partidos
    }


@app.get("/api/spark_results")
def get_spark_results():
    """Retorna el último documento de resultados analíticos calculados por Spark en MongoDB."""
    database = get_db()
    doc = database["resultados_spark"].find_one({}, {"_id": 0}, sort=[("_id", -1)])
    if not doc:
        raise HTTPException(
            status_code=404,
            detail="No hay resultados de Spark almacenados en MongoDB aún."
        )
    return {
        "status": "success",
        "data": doc
    }


def store_partidos(partidos: list) -> dict:
    """
    Almacena partidos en MongoDB usando upsert para deduplicación.
    Retorna conteo de insertados, duplicados y errores.
    """
    database = get_db()
    collection = database["partidos"]

    insertados = 0
    duplicados = 0
    errores = 0

    operations = []
    for p in partidos:
        # Validación básica antes de insertar
        if not p.get("equipo_local") or not p.get("equipo_visitante"):
            errores += 1
            continue

        filtro = {
            "fecha": p.get("fecha"),
            "equipo_local": p["equipo_local"],
            "equipo_visitante": p["equipo_visitante"],
            "temporada": p.get("temporada")
        }

        operations.append(
            UpdateOne(filtro, {"$setOnInsert": p}, upsert=True)
        )

    if operations:
        try:
            result = collection.bulk_write(operations, ordered=False)
            insertados = result.upserted_count
            duplicados = result.matched_count
        except BulkWriteError as bwe:
            insertados = bwe.details.get('nUpserted', 0)
            duplicados = bwe.details.get('nMatched', 0)
            errores += len(bwe.details.get('writeErrors', []))
            logger.error(f"Errores en bulk write: {len(bwe.details.get('writeErrors', []))}")

    logger.info(f"Ingesta completada: {insertados} insertados, {duplicados} duplicados, {errores} errores")
    return {
        "insertados": insertados,
        "duplicados": duplicados,
        "errores": errores
    }


# =====================================================
# Endpoints heredados de Tarea 1 (compatibilidad)
# =====================================================

@app.get("/api/q1")
def get_proximos_partidos(equipo: str = Query(...)):
    """Q1: Próximos partidos de un equipo (legacy Tarea 1)."""
    database = get_db()
    collection = database["partidos"]
    partidos = list(collection.find(
        {"$or": [{"equipo_local": equipo}, {"equipo_visitante": equipo}], "estado": "Pendiente"},
        {"_id": 0}
    ).limit(10))
    return {"status": "success", "data": partidos}


@app.get("/api/q2")
def get_ultimos_partidos(equipo: str = Query(...)):
    """Q2: Últimos partidos de un equipo (legacy Tarea 1)."""
    database = get_db()
    collection = database["partidos"]
    partidos = list(collection.find(
        {"$or": [{"equipo_local": equipo}, {"equipo_visitante": equipo}], "estado": "FT"},
        {"_id": 0}
    ).sort("fecha", -1).limit(10))
    return {"status": "success", "data": partidos}


@app.get("/api/q5")
def get_tabla_posiciones():
    """Q5: Tabla de posiciones (legacy Tarea 1, ahora desde MongoDB)."""
    database = get_db()
    pipeline = [
        {"$match": {"estado": "FT"}},
        {"$group": {
            "_id": "$equipo_local",
            "PJ": {"$sum": 1},
            "GF": {"$sum": "$goles_local"},
            "GC": {"$sum": "$goles_visitante"},
        }},
        {"$sort": {"GF": -1}}
    ]
    data = list(database["partidos"].aggregate(pipeline))
    return {"status": "success", "data": data}
