"""
Procesador Distribuido con Apache Spark RDD - Tarea 2 y Tarea 3
Ejecuta:
1. Conexión y lectura masiva desde MongoDB (con medición de latencia)
2. Limpieza y transformación distribuida mediante RDD
3. Modelado de contribuciones estadísticas por equipo
4. 8 Consultas analíticas distribuidas
5. Persistencia de resultados en MongoDB (colección independiente)
6. Preparación dimensional e indexación distribuida hacia Elasticsearch (Tarea 3)
7. Experimentos de rendimiento (opcional en Tarea 3 vía RUN_EXPERIMENTS=true)
8. Caso de prueba de referencia para validación de exactitud
"""

import os
import sys
import time
import json
import logging
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

from pyspark.sql import SparkSession

from cleaning import ejecutar_limpieza, partido_a_contribuciones
from queries import ejecutar_todas_las_consultas
from es_queries import preparar_todas_para_elasticsearch
from es_indexer import indexar_todas_las_consultas
from experiments import (
    ejecutar_experimento_volumen,
    ejecutar_experimento_particiones,
    medir_rendimiento_mongodb
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger("SparkProcessor")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "futbol_chileno")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
INDEX_TO_ELASTICSEARCH = os.getenv("INDEX_TO_ELASTICSEARCH", "true").lower() == "true"
RUN_EXPERIMENTS = os.getenv("RUN_EXPERIMENTS", "false").lower() == "true"


def esperar_mongodb(uri: str, max_intentos: int = 15, delay: int = 2) -> MongoClient:
    """Espera a que MongoDB esté listo y retorna el cliente."""
    logger.info(f"Conectando a MongoDB en {uri}...")
    for intento in range(1, max_intentos + 1):
        try:
            client = MongoClient(uri, serverSelectionTimeoutMS=2000)
            client.admin.command('ping')
            logger.info("✓ Conexión establecida exitosamente con MongoDB.")
            return client
        except (ConnectionFailure, Exception) as e:
            logger.warning(f"Intento {intento}/{max_intentos} fallido: {e}. Reintentando en {delay}s...")
            time.sleep(delay)
    logger.error("No se pudo conectar a MongoDB.")
    sys.exit(1)


def inicializar_spark() -> tuple[SparkSession, any]:
    """Inicializa la sesión de Spark local optimizada para RDD batch processing."""
    logger.info("Inicializando Apache Spark Session...")
    spark = SparkSession.builder \
        .appName("FutbolChilenoSparkProcessor") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.ui.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    logger.info(f"✓ Spark inicializado. Versión: {sc.version}, Master: {sc.master}")
    return spark, sc


def verificar_caso_de_referencia(sc):
    """
    Caso de prueba de referencia con cálculo manual independiente
    para validar la corrección matemática de las consultas Spark.
    """
    logger.info("=" * 60)
    logger.info("CASO DE PRUEBA DE REFERENCIA (Validación de Corrección)")
    logger.info("=" * 60)

    # Dataset pequeño conocido de 3 partidos
    partidos_test = [
        {
            "fecha": "2024-03-01",
            "temporada": "2024",
            "competicion": "Primera División",
            "equipo_local": "Colo Colo",
            "equipo_visitante": "Universidad de Chile",
            "goles_local": 2,
            "goles_visitante": 1,
            "estado": "FT"
        },
        {
            "fecha": "2024-03-08",
            "temporada": "2024",
            "competicion": "Primera División",
            "equipo_local": "Universidad Católica",
            "equipo_visitante": "Colo Colo",
            "goles_local": 1,
            "goles_visitante": 1,
            "estado": "FT"
        },
        {
            "fecha": "2024-03-15",
            "temporada": "2024",
            "competicion": "Primera División",
            "equipo_local": "Universidad de Chile",
            "equipo_visitante": "Universidad Católica",
            "goles_local": 0,
            "goles_visitante": 3,
            "estado": "FT"
        }
    ]

    # Valores esperados calculados a mano:
    # Colo Colo:
    #   vs U. de Chile: 2-1 (Victoria, 3 pts, GF 2, GC 1)
    #   vs U. Catolica: 1-1 (Empate, 1 pt, GF 1, GC 1)
    #   Total: PJ=2, V=1, E=1, D=0, GF=3, GC=2, Dif=+1, Pts=4, %V=50.0%, PromPts=2.0
    # U. Católica:
    #   vs Colo Colo: 1-1 (Empate, 1 pt, GF 1, GC 1)
    #   vs U. Chile: 3-0 (Victoria, 3 pts, GF 3, GC 0)
    #   Total: PJ=2, V=1, E=1, D=0, GF=4, GC=1, Dif=+3, Pts=4, %V=50.0%, PromPts=2.0
    # U. de Chile:
    #   vs Colo Colo: 1-2 (Derrota, 0 pts, GF 1, GC 2)
    #   vs U. Catolica: 0-3 (Derrota, 0 pts, GF 0, GC 3)
    #   Total: PJ=2, V=0, E=0, D=2, GF=1, GC=5, Dif=-4, Pts=0, %V=0.0%, PromPts=0.0

    rdd_partidos, rdd_contrib, stats = ejecutar_limpieza(sc, partidos_test)
    resultados = ejecutar_todas_las_consultas(rdd_partidos, rdd_contrib)

    # Verificación Q1 y Q3 para Colo Colo
    q1 = {x["equipo"]: x for x in resultados["Q1_estadisticas_por_equipo"]}
    q3 = {x["equipo"]: x for x in resultados["Q3_puntos_y_rendimiento"]}

    assert q1["Colo Colo"]["PJ"] == 2, "Error en PJ Colo Colo"
    assert q1["Colo Colo"]["victorias"] == 1, "Error en Victorias Colo Colo"
    assert q1["Colo Colo"]["empates"] == 1, "Error en Empates Colo Colo"
    assert q1["Colo Colo"]["derrotas"] == 0, "Error en Derrotas Colo Colo"
    assert q3["Colo Colo"]["puntos_acumulados"] == 4, "Error en Puntos Colo Colo"
    assert q3["Colo Colo"]["porcentaje_victorias"] == 50.0, "Error en %V Colo Colo"
    assert q3["Colo Colo"]["promedio_puntos_por_partido"] == 2.0, "Error en Prom Pts Colo Colo"

    logger.info("✓ Caso de referencia validado con 100% de coincidencia exacta con cálculo manual.")
    return True


def cargar_datos_mongodb(client: MongoClient, db_name: str) -> tuple[list, dict]:
    """
    Carga masiva desde MongoDB midiendo el tiempo de lectura (3 repeticiones requeridas).
    """
    db = client[db_name]
    collection = db["partidos"]

    total_docs = collection.count_documents({})
    logger.info(f"Total de documentos en MongoDB (colección 'partidos'): {total_docs}")

    if total_docs == 0:
        logger.warning("No hay partidos en MongoDB. Generando datos de respaldo...")
        from seed_data import generar_dataset_completo
        seed_partidos = generar_dataset_completo(min_partidos=1200)
        collection.insert_many(seed_partidos)
        total_docs = collection.count_documents({})
        logger.info(f"Insertados {total_docs} partidos de respaldo en MongoDB.")

    # Medir tiempo de lectura masiva 3 veces
    tiempos_lectura = []
    datos = []
    for i in range(3):
        t0 = time.time()
        datos = list(collection.find({}, {"_id": 0}))
        dt = time.time() - t0
        tiempos_lectura.append(dt)
        logger.info(f"Lectura masiva #{i+1}: {dt:.4f}s ({len(datos)} registros)")

    tiempo_promedio_lectura = sum(tiempos_lectura) / len(tiempos_lectura)
    metricas_lectura = {
        "tiempos_s": [round(t, 4) for t in tiempos_lectura],
        "promedio_s": round(tiempo_promedio_lectura, 4),
        "promedio_por_doc_ms": round((tiempo_promedio_lectura / max(len(datos), 1)) * 1000, 4)
    }

    return datos, metricas_lectura


def guardar_resultados_en_mongodb(client: MongoClient, db_name: str, payload: dict):
    """
    Guarda los resultados analíticos en la colección independiente 'resultados_spark'
    sin sobrescribir ni modificar la colección original 'partidos'.
    """
    db = client[db_name]
    col_resultados = db["resultados_spark"]
    res = col_resultados.insert_one(payload)
    logger.info(f"✓ Resultados analíticos persistidos en MongoDB con ID: {res.inserted_id}")


def imprimir_resumen_tablas(exp_volumen: dict, exp_particiones: dict, metricas_mongo: dict):
    """Imprime tablas comparativas formateadas para el informe técnico."""
    print("\n" + "=" * 80)
    print("                 TABLAS DE RESULTADOS PARA INFORME TÉCNICO")
    print("=" * 80)

    print("\n[Tabla 1] Rendimiento de E/S en MongoDB (3 repeticiones)")
    print("-" * 65)
    print(f"{'Operación':<20} | {'Tiempo Promedio (s)':<20} | {'Por Documento (ms)':<20}")
    print("-" * 65)
    if "escritura" in metricas_mongo:
        print(f"{'Escritura Masiva':<20} | {metricas_mongo['escritura']['promedio_s']:<20} | {metricas_mongo['escritura']['promedio_por_doc_ms']:<20}")
    print(f"{'Lectura Masiva':<20} | {metricas_mongo['lectura']['promedio_s']:<20} | {metricas_mongo['lectura']['promedio_por_doc_ms']:<20}")
    print("-" * 65)

    print("\n[Tabla 2] Experimento 1: Escalamiento por Volumen de Datos (1 Partición)")
    print("-" * 75)
    headers = ["Consulta", "N (~1000) [ms]", "N/2 (~500) [ms]", "N/4 (~250) [ms]"]
    print(f"{headers[0]:<12} | {headers[1]:<18} | {headers[2]:<18} | {headers[3]:<18}")
    print("-" * 75)
    queries = [f"Q{i}" for i in range(1, 9)]
    for q in queries:
        t_n = exp_volumen.get("N", {}).get("tiempos_promedio_ms", {}).get(q, 0.0)
        t_n2 = exp_volumen.get("N/2", {}).get("tiempos_promedio_ms", {}).get(q, 0.0)
        t_n4 = exp_volumen.get("N/4", {}).get("tiempos_promedio_ms", {}).get(q, 0.0)
        print(f"{q:<12} | {t_n:<18} | {t_n2:<18} | {t_n4:<18}")
    print("-" * 75)

    print("\n[Tabla 3] Experimento 2: Escalamiento por Paralelismo (Dataset N Completo)")
    print("-" * 75)
    headers2 = ["Consulta", "1 Partición [ms]", "2 Particiones [ms]", "4 Particiones [ms]"]
    print(f"{headers2[0]:<12} | {headers2[1]:<18} | {headers2[2]:<18} | {headers2[3]:<18}")
    print("-" * 75)
    for q in queries:
        t_p1 = exp_particiones.get("1_particiones", {}).get("tiempos_promedio_ms", {}).get(q, 0.0)
        t_p2 = exp_particiones.get("2_particiones", {}).get("tiempos_promedio_ms", {}).get(q, 0.0)
        t_p4 = exp_particiones.get("4_particiones", {}).get("tiempos_promedio_ms", {}).get(q, 0.0)
        print(f"{q:<12} | {t_p1:<18} | {t_p2:<18} | {t_p4:<18}")
    print("-" * 75)


def main():
    logger.info("=" * 60)
    logger.info("INICIANDO PROCESAMIENTO DISTRIBUIDO - TAREA 2")
    logger.info("=" * 60)

    # 1. Conexión a MongoDB
    client = esperar_mongodb(MONGO_URI)

    # 2. Inicializar Spark
    spark, sc = inicializar_spark()

    try:
        # 3. Caso de prueba de referencia
        verificar_caso_de_referencia(sc)

        # 4. Lectura masiva desde MongoDB
        partidos_raw, metricas_lectura = cargar_datos_mongodb(client, MONGO_DB)

        # 5. Limpieza y preparación distribuida con Spark RDD
        logger.info("\nIniciando proceso de limpieza y modelado con RDDs...")
        t_clean_start = time.time()
        rdd_finalizados, rdd_contribuciones, stats_limpieza = ejecutar_limpieza(sc, partidos_raw)
        t_clean_elapsed = time.time() - t_clean_start
        logger.info(f"✓ Limpieza completada en {t_clean_elapsed:.3f}s")

        # 6. Ejecución de las 8 consultas analíticas
        logger.info("\nEjecutando las 8 consultas analíticas...")
        t_queries_start = time.time()
        resultados_consultas = ejecutar_todas_las_consultas(rdd_finalizados, rdd_contribuciones)
        t_queries_elapsed = time.time() - t_queries_start
        logger.info(f"✓ 8 Consultas completadas en {t_queries_elapsed:.3f}s")

        # Muestra de resultados
        print("\n--- RESUMEN DE CONSULTAS EJECUTADAS ---")
        print(f"Q1 (Equipos): {len(resultados_consultas['Q1_estadisticas_por_equipo'])} equipos analizados.")
        print(f"Q4 (Distribución): {resultados_consultas['Q4_distribucion_resultados']}")
        print(f"Q5 (Promedio Goles): {resultados_consultas['Q5_promedio_goles']['promedio_goles_por_partido']} goles/partido")
        print(f"Q7 (Top 3 Ofensivos): {resultados_consultas['Q7_rendimiento_ofensivo'][:3]}")

        # 7. Persistencia de resultados analíticos en MongoDB
        payload_mongo = {
            "fecha_ejecucion": datetime.utcnow().isoformat(),
            "total_partidos_crudos": len(partidos_raw),
            "stats_limpieza": stats_limpieza,
            "metricas_lectura_mongodb": metricas_lectura,
            "resultados_consultas": resultados_consultas,
        }
        guardar_resultados_en_mongodb(client, MONGO_DB, payload_mongo)

        # 8. Preparación dimensional e indexación en Elasticsearch (Tarea 3)
        if INDEX_TO_ELASTICSEARCH:
            logger.info("\nPreparando salidas dimensionales e indexando en Elasticsearch...")
            rdds_es = preparar_todas_para_elasticsearch(
                rdd_finalizados,
                rdd_contribuciones,
                resultados_consultas,
            )
            resumen_es = indexar_todas_las_consultas(rdds_es, ELASTICSEARCH_URL)
            resumen_es["fecha_indexacion"] = datetime.utcnow().isoformat()

            with open("es_indexing_stats.json", "w", encoding="utf-8") as f:
                json.dump(resumen_es, f, indent=2, ensure_ascii=False)
            logger.info("✓ Métricas de indexación guardadas en 'es_indexing_stats.json'.")

            client[MONGO_DB]["resultados_indexacion_es"].insert_one({**resumen_es})
            logger.info("✓ Métricas de indexación persistidas en MongoDB colección 'resultados_indexacion_es'.")
        else:
            logger.info("Indexación en Elasticsearch desactivada (INDEX_TO_ELASTICSEARCH=false).")

        # 9. Experimentos de Rendimiento (opcional, heredado de Tarea 2)
        if RUN_EXPERIMENTS:
            logger.info("\nIniciando Batería de Experimentos (Tarea 2)...")
            partidos_limpios_list = rdd_finalizados.collect()

            # Benchmark MongoDB aislado
            metricas_mongo_full = medir_rendimiento_mongodb(MONGO_URI, MONGO_DB, partidos_limpios_list, repeticiones=3)

            # Experimento 1: Volumen (N, N/2, N/4)
            exp1_volumen = ejecutar_experimento_volumen(sc, partidos_limpios_list, repeticiones=3)

            # Experimento 2: Paralelismo (1, 2, 4 particiones)
            exp2_particiones = ejecutar_experimento_particiones(sc, partidos_limpios_list, repeticiones=3)

            # Imprimir y consolidar
            imprimir_resumen_tablas(exp1_volumen, exp2_particiones, metricas_mongo_full)

            # Guardar archivo consolidado de experimentos para el informe
            archivo_salida = "resultados_experimentos.json"
            datos_experimento = {
                "fecha": datetime.utcnow().isoformat(),
                "partidos_validos_totales": len(partidos_limpios_list),
                "metricas_mongodb": metricas_mongo_full,
                "experimento_1_volumen": exp1_volumen,
                "experimento_2_paralelismo": exp2_particiones,
                "stats_limpieza": stats_limpieza
            }
            with open(archivo_salida, "w", encoding="utf-8") as f:
                json.dump(datos_experimento, f, indent=2, ensure_ascii=False)
            logger.info(f"✓ Resultados de experimentos guardados en '{archivo_salida}'.")

            # Persistir también en MongoDB colección resultados_experimentos
            client[MONGO_DB]["resultados_experimentos"].insert_one({**datos_experimento})
            logger.info("✓ Experimentos persistidos en MongoDB colección 'resultados_experimentos'.")
        else:
            logger.info("Experimentos de escalamiento de Tarea 2 omitidos (RUN_EXPERIMENTS=false).")

    finally:
        sc.stop()
        spark.stop()
        client.close()
        logger.info("Ejecución finalizada exitosamente.")


if __name__ == "__main__":
    main()
