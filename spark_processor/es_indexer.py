"""
Módulo de indexación distribuida desde Apache Spark RDD hacia Elasticsearch (Tarea 3).

Define los mappings explícitos de los 8 índices analíticos, crea los índices si no
existen e indexa cada RDD mediante operaciones mapPartitions + _bulk con _id determinista,
evitando duplicaciones en re-ejecuciones y registrando métricas de carga.
"""

import json
import time
import logging
import requests

logger = logging.getLogger("ElasticsearchIndexer")

DATE_FORMAT = "yyyy-MM-dd||strict_date_optional_time"

INDEX_MAPPINGS = {
    "futbol_q1_estadisticas": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "equipo": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "PJ": {"type": "integer"},
                "victorias": {"type": "integer"},
                "empates": {"type": "integer"},
                "derrotas": {"type": "integer"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q2_goles": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "equipo": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "GF": {"type": "integer"},
                "GC": {"type": "integer"},
                "diferencia": {"type": "integer"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q3_rendimiento": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "equipo": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "puntos_acumulados": {"type": "integer"},
                "PJ": {"type": "integer"},
                "victorias": {"type": "integer"},
                "porcentaje_victorias": {"type": "float"},
                "promedio_puntos_por_partido": {"type": "float"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q4_distribucion": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "tipo_resultado": {"type": "keyword"},
                "partidos": {"type": "integer"},
                "total_temporada": {"type": "integer"},
                "porcentaje_temporada": {"type": "float"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q5_promedio_goles": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "total_goles": {"type": "integer"},
                "partidos": {"type": "integer"},
                "promedio_goles_por_partido": {"type": "float"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q6_partidos_periodo": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "periodo_mes": {"type": "keyword"},
                "fecha_periodo": {"type": "date", "format": DATE_FORMAT},
                "anio": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "partidos": {"type": "integer"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q7_ofensivo": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "equipo": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "goles_a_favor": {"type": "integer"},
                "PJ": {"type": "integer"},
                "promedio_goles_equipo": {"type": "float"},
                "posicion_temporada": {"type": "integer"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
    "futbol_q8_mas_goles": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "query_id": {"type": "keyword"},
                "fecha": {"type": "date", "format": DATE_FORMAT},
                "fecha_str": {"type": "keyword"},
                "anio": {"type": "keyword"},
                "temporada": {"type": "keyword"},
                "competicion": {"type": "keyword"},
                "equipo_local": {"type": "keyword"},
                "equipo_visitante": {"type": "keyword"},
                "equipo": {"type": "keyword"},
                "goles_local": {"type": "integer"},
                "goles_visitante": {"type": "integer"},
                "total_goles": {"type": "integer"},
                "marcador": {"type": "keyword"},
                "partido_resumen": {"type": "keyword"},
                "es_top20_global": {"type": "boolean"},
                "timestamp_indexacion": {"type": "date", "format": DATE_FORMAT},
            }
        },
    },
}


def esperar_elasticsearch(es_url: str, max_intentos: int = 20, delay: int = 3) -> bool:
    """Espera a que el clúster de Elasticsearch responda saludable."""
    base_url = es_url.rstrip("/")
    logger.info(f"Conectando a Elasticsearch en {base_url}...")
    for intento in range(1, max_intentos + 1):
        try:
            resp = requests.get(f"{base_url}/_cluster/health", timeout=3)
            if resp.status_code == 200:
                data = resp.json()
                logger.info(
                    f"[OK] Elasticsearch listo (cluster: {data.get('cluster_name')}, "
                    f"status: {data.get('status')})."
                )
                return True
        except Exception as e:
            logger.warning(
                f"Intento {intento}/{max_intentos} Elasticsearch no disponible: {e}. "
                f"Reintentando en {delay}s..."
            )
        time.sleep(delay)
    raise ConnectionError(f"No se pudo conectar a Elasticsearch en {base_url}")


def asegurar_indices(es_url: str) -> None:
    """
    Crea los 8 índices en Elasticsearch con sus mappings explícitos si aún no existen.
    No elimina índices existentes para preservar la prueba de idempotencia en re-ejecuciones.
    """
    base_url = es_url.rstrip("/")
    for index_name, schema in INDEX_MAPPINGS.items():
        head_resp = requests.head(f"{base_url}/{index_name}", timeout=5)
        if head_resp.status_code == 404:
            put_resp = requests.put(f"{base_url}/{index_name}", json=schema, timeout=10)
            put_resp.raise_for_status()
            logger.info(f"Índice '{index_name}' creado con mapping explícito.")
        elif head_resp.status_code == 200:
            logger.info(f"Índice '{index_name}' ya existe (se actualizarán documentos por _id).")
        else:
            head_resp.raise_for_status()


def indexar_rdd_en_elasticsearch(rdd_docs, index_name: str, es_url: str, batch_size: int = 200) -> dict:
    """
    Indexa un RDD de tuplas (doc_id, doc_dict) en Elasticsearch usando mapPartitions + _bulk.
    """
    base_url = es_url.rstrip("/")
    target_index = index_name
    target_batch_size = batch_size

    def _enviar_particion(iterator):
        session = requests.Session()
        headers = {"Content-Type": "application/x-ndjson"}
        bulk_url = f"{base_url}/_bulk"

        enviados = 0
        creados = 0
        actualizados = 0
        errores = 0
        buffer = []

        def flush(batch):
            nonlocal enviados, creados, actualizados, errores
            if not batch:
                return
            lines = []
            for doc_id, doc in batch:
                lines.append(json.dumps({"index": {"_index": target_index, "_id": doc_id}}, ensure_ascii=False))
                lines.append(json.dumps(doc, ensure_ascii=False))
            payload = "\n".join(lines) + "\n"
            enviados += len(batch)

            try:
                resp = session.post(bulk_url, data=payload.encode("utf-8"), headers=headers, timeout=30)
                resp.raise_for_status()
                body = resp.json()
                for item in body.get("items", []):
                    res_info = item.get("index", {})
                    if "error" in res_info:
                        errores += 1
                    else:
                        outcome = res_info.get("result")
                        if outcome == "created":
                            creados += 1
                        else:
                            actualizados += 1
            except Exception:
                errores += len(batch)

        for item in iterator:
            buffer.append(item)
            if len(buffer) >= target_batch_size:
                flush(buffer)
                buffer = []

        if buffer:
            flush(buffer)

        session.close()
        yield {
            "total_enviados": enviados,
            "creados": creados,
            "actualizados": actualizados,
            "errores": errores,
        }

    def _combinar_stats(a, b):
        return {
            "total_enviados": a["total_enviados"] + b["total_enviados"],
            "creados": a["creados"] + b["creados"],
            "actualizados": a["actualizados"] + b["actualizados"],
            "errores": a["errores"] + b["errores"],
        }

    cero = {"total_enviados": 0, "creados": 0, "actualizados": 0, "errores": 0}

    t0 = time.time()
    stats = rdd_docs.mapPartitions(_enviar_particion).fold(cero, _combinar_stats)
    requests.post(f"{base_url}/{target_index}/_refresh", timeout=10).raise_for_status()
    elapsed_ms = round((time.time() - t0) * 1000, 2)

    count_resp = requests.get(f"{base_url}/{target_index}/_count", timeout=10)
    count_resp.raise_for_status()
    total_en_es = count_resp.json().get("count", 0)

    return {
        "indice": target_index,
        **stats,
        "total_en_es": total_en_es,
        "tiempo_ms": elapsed_ms,
    }


def imprimir_tabla_indexacion(resumen: dict) -> None:
    """Imprime un resumen tabular con las métricas de indexación en Elasticsearch."""
    print("\n" + "=" * 95)
    print("               INDEXACIÓN SPARK -> ELASTICSEARCH (TAREA 3)")
    print("=" * 95)
    print(
        f"{'Índice':<28} | {'Enviados':<9} | {'Nuevos':<8} | {'Actualiz.':<9} | "
        f"{'Errores':<7} | {'Total ES':<9} | {'Tiempo [ms]':<11}"
    )
    print("-" * 95)
    for item in resumen["indices"]:
        print(
            f"{item['indice']:<28} | {item['total_enviados']:<9} | {item['creados']:<8} | "
            f"{item['actualizados']:<9} | {item['errores']:<7} | {item['total_en_es']:<9} | "
            f"{item['tiempo_ms']:<11}"
        )
    print("-" * 95)
    print(
        f"{'TOTAL':<28} | {resumen['total_enviados']:<9} | {resumen['total_creados']:<8} | "
        f"{resumen['total_actualizados']:<9} | {resumen['total_errores']:<7} | "
        f"{resumen['total_docs_en_es']:<9} | {resumen['tiempo_total_ms']:<11}"
    )
    print("=" * 95)


def indexar_todas_las_consultas(rdds_por_indice: dict, es_url: str) -> dict:
    """Orquesta la creación de mappings e indexación de los 8 índices analíticos."""
    esperar_elasticsearch(es_url)
    asegurar_indices(es_url)

    t_global = time.time()
    resultados_indices = []
    for index_name, rdd_docs in rdds_por_indice.items():
        logger.info(f"Indexando en Elasticsearch -> {index_name}...")
        metricas = indexar_rdd_en_elasticsearch(rdd_docs, index_name, es_url)
        resultados_indices.append(metricas)
        logger.info(
            f"  [OK] {index_name}: enviados={metricas['total_enviados']}, "
            f"creados={metricas['creados']}, actualizados={metricas['actualizados']}, "
            f"total_es={metricas['total_en_es']} ({metricas['tiempo_ms']}ms)"
        )

    tiempo_total_ms = round((time.time() - t_global) * 1000, 2)
    resumen = {
        "elasticsearch_url": es_url,
        "tiempo_total_ms": tiempo_total_ms,
        "total_enviados": sum(x["total_enviados"] for x in resultados_indices),
        "total_creados": sum(x["creados"] for x in resultados_indices),
        "total_actualizados": sum(x["actualizados"] for x in resultados_indices),
        "total_errores": sum(x["errores"] for x in resultados_indices),
        "total_docs_en_es": sum(x["total_en_es"] for x in resultados_indices),
        "indices": resultados_indices,
    }
    imprimir_tabla_indexacion(resumen)
    return resumen
