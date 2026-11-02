"""
Módulo de experimentos de rendimiento para Tarea 2.
Evalúa el comportamiento de Spark con distintos volúmenes de datos y configuraciones de particiones.
"""

import time
import logging
from cleaning import ejecutar_limpieza, partido_a_contribuciones, es_finalizado
from queries import (
    q1_estadisticas_por_equipo, q2_goles_por_equipo, q3_puntos_y_rendimiento,
    q4_distribucion_resultados, q5_promedio_goles, q6_partidos_por_periodo,
    q7_rendimiento_ofensivo, q8_partidos_con_mas_goles
)

logger = logging.getLogger(__name__)

QUERY_FUNCTIONS_CONTRIB = {
    "Q1": q1_estadisticas_por_equipo,
    "Q2": q2_goles_por_equipo,
    "Q3": q3_puntos_y_rendimiento,
    "Q7": q7_rendimiento_ofensivo,
}

QUERY_FUNCTIONS_PARTIDOS = {
    "Q4": q4_distribucion_resultados,
    "Q5": q5_promedio_goles,
    "Q6": q6_partidos_por_periodo,
    "Q8": q8_partidos_con_mas_goles,
}


def medir_consulta(func, rdd, nombre: str) -> dict:
    """Ejecuta una consulta y mide el tiempo de ejecución."""
    start = time.time()
    resultado = func(rdd)
    elapsed = time.time() - start
    logger.info(f"  {nombre}: {elapsed:.4f}s")
    return {
        "consulta": nombre,
        "tiempo_s": round(elapsed, 4),
        "tiempo_ms": round(elapsed * 1000, 2),
    }


def ejecutar_experimento_volumen(sc, partidos_limpios: list, repeticiones: int = 3) -> dict:
    """
    Experimento 1: Escalamiento por Volumen de Datos (N, N/2, N/4).
    Se mantiene 1 partición fija y se varía el volumen de datos.
    El submuestreo se realiza en Spark con rdd.sample() o take().
    """
    logger.info("=" * 60)
    logger.info("EXPERIMENTO 1: Escalamiento por Volumen de Datos")
    logger.info("=" * 60)

    N = len(partidos_limpios)
    volumenes = {
        "N": N,
        "N/2": N // 2,
        "N/4": N // 4,
    }

    resultados = {}

    for vol_label, vol_size in volumenes.items():
        logger.info(f"\n--- Volumen: {vol_label} ({vol_size} partidos) ---")
        tiempos_por_query = {f"Q{i}": [] for i in range(1, 9)}

        for rep in range(repeticiones):
            logger.info(f"  Repetición {rep + 1}/{repeticiones}")

            # Submuestreo en Spark (1 partición fija)
            rdd_partidos = sc.parallelize(partidos_limpios[:vol_size], numSlices=1)
            rdd_partidos.cache()

            # Generar contribuciones
            rdd_contrib = rdd_partidos.flatMap(partido_a_contribuciones)
            rdd_contrib.cache()

            # Ejecutar cada consulta y medir tiempo
            for qname, func in QUERY_FUNCTIONS_CONTRIB.items():
                t = medir_consulta(func, rdd_contrib, qname)
                tiempos_por_query[qname].append(t["tiempo_ms"])

            for qname, func in QUERY_FUNCTIONS_PARTIDOS.items():
                t = medir_consulta(func, rdd_partidos, qname)
                tiempos_por_query[qname].append(t["tiempo_ms"])

            rdd_partidos.unpersist()
            rdd_contrib.unpersist()

        # Promediar tiempos
        promedios = {}
        for qname, tiempos in tiempos_por_query.items():
            promedios[qname] = round(sum(tiempos) / len(tiempos), 2)

        resultados[vol_label] = {
            "volumen": vol_size,
            "particiones": 1,
            "tiempos_promedio_ms": promedios,
            "tiempos_detalle_ms": tiempos_por_query,
        }

    return resultados


def ejecutar_experimento_particiones(sc, partidos_limpios: list, repeticiones: int = 3) -> dict:
    """
    Experimento 2: Escalamiento por Paralelismo (1, 2, 4 particiones).
    Se usa el dataset completo y se varía la cantidad de particiones del RDD.
    """
    logger.info("=" * 60)
    logger.info("EXPERIMENTO 2: Escalamiento por Paralelismo")
    logger.info("=" * 60)

    particiones_config = [1, 2, 4]
    resultados = {}

    for num_particiones in particiones_config:
        logger.info(f"\n--- Particiones: {num_particiones} ---")
        tiempos_por_query = {f"Q{i}": [] for i in range(1, 9)}

        for rep in range(repeticiones):
            logger.info(f"  Repetición {rep + 1}/{repeticiones}")

            # Crear RDD con las particiones indicadas
            rdd_partidos = sc.parallelize(partidos_limpios, numSlices=1)
            rdd_partidos = rdd_partidos.repartition(num_particiones)
            rdd_partidos.cache()

            # Generar contribuciones
            rdd_contrib = rdd_partidos.flatMap(partido_a_contribuciones)
            rdd_contrib.cache()

            # Forzar materialización del cache
            rdd_partidos.count()
            rdd_contrib.count()

            # Ejecutar cada consulta y medir tiempo
            for qname, func in QUERY_FUNCTIONS_CONTRIB.items():
                t = medir_consulta(func, rdd_contrib, qname)
                tiempos_por_query[qname].append(t["tiempo_ms"])

            for qname, func in QUERY_FUNCTIONS_PARTIDOS.items():
                t = medir_consulta(func, rdd_partidos, qname)
                tiempos_por_query[qname].append(t["tiempo_ms"])

            rdd_partidos.unpersist()
            rdd_contrib.unpersist()

        # Promediar tiempos
        promedios = {}
        for qname, tiempos in tiempos_por_query.items():
            promedios[qname] = round(sum(tiempos) / len(tiempos), 2)

        resultados[f"{num_particiones}_particiones"] = {
            "volumen": len(partidos_limpios),
            "particiones": num_particiones,
            "tiempos_promedio_ms": promedios,
            "tiempos_detalle_ms": tiempos_por_query,
        }

    return resultados


def medir_rendimiento_mongodb(mongo_uri: str, mongo_db: str, partidos: list, repeticiones: int = 3) -> dict:
    """
    Mide el rendimiento de operaciones de escritura y lectura en MongoDB.
    Repite las mediciones al menos 3 veces y reporta promedios.
    """
    from pymongo import MongoClient

    logger.info("=" * 60)
    logger.info("MEDICIÓN DE RENDIMIENTO DE MongoDB")
    logger.info("=" * 60)

    client = MongoClient(mongo_uri)
    db = client[mongo_db]

    tiempos_escritura = []
    tiempos_lectura = []

    for rep in range(repeticiones):
        logger.info(f"  Repetición {rep + 1}/{repeticiones}")

        # --- Escritura ---
        # Usar colección temporal para mediciones
        col_temp = db["benchmark_temp"]
        col_temp.drop()

        start = time.time()
        col_temp.insert_many(partidos)
        t_escritura = time.time() - start
        tiempos_escritura.append(t_escritura)
        logger.info(f"    Escritura: {t_escritura:.4f}s ({len(partidos)} docs)")

        # --- Lectura ---
        start = time.time()
        datos = list(col_temp.find({}, {"_id": 0}))
        t_lectura = time.time() - start
        tiempos_lectura.append(t_lectura)
        logger.info(f"    Lectura: {t_lectura:.4f}s ({len(datos)} docs)")

        col_temp.drop()

    avg_escritura = sum(tiempos_escritura) / len(tiempos_escritura)
    avg_lectura = sum(tiempos_lectura) / len(tiempos_lectura)

    return {
        "repeticiones": repeticiones,
        "total_documentos": len(partidos),
        "escritura": {
            "tiempos_s": [round(t, 4) for t in tiempos_escritura],
            "promedio_s": round(avg_escritura, 4),
            "promedio_por_doc_ms": round((avg_escritura / max(len(partidos), 1)) * 1000, 4),
        },
        "lectura": {
            "tiempos_s": [round(t, 4) for t in tiempos_lectura],
            "promedio_s": round(avg_lectura, 4),
            "promedio_por_doc_ms": round((avg_lectura / max(len(partidos), 1)) * 1000, 4),
        },
    }

