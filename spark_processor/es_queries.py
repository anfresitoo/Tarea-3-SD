"""
Preparación de resultados de las 8 consultas analíticas (Tarea 2)
para indexación en Elasticsearch y visualización interactiva en Kibana (Tarea 3).

Reutiliza los RDDs limpios y de contribuciones generados por cleaning.py,
preservando las dimensiones (equipo, temporada, competicion, anio, periodo_mes)
y asignando identificadores deterministicos (_id) para garantizar idempotencia.
"""

import re
import unicodedata
from datetime import datetime, timezone


INDICES_ES = {
    "Q1": "futbol_q1_estadisticas",
    "Q2": "futbol_q2_goles",
    "Q3": "futbol_q3_rendimiento",
    "Q4": "futbol_q4_distribucion",
    "Q5": "futbol_q5_promedio_goles",
    "Q6": "futbol_q6_partidos_periodo",
    "Q7": "futbol_q7_ofensivo",
    "Q8": "futbol_q8_mas_goles",
}


def slugify_id(texto: str) -> str:
    """Convierte un texto en un slug ASCII limpio y determinista para _id en Elasticsearch."""
    normalizado = unicodedata.normalize("NFKD", str(texto or "")).encode("ascii", "ignore").decode("ascii")
    normalizado = normalizado.lower().strip()
    normalizado = re.sub(r"[^a-z0-9]+", "-", normalizado)
    return normalizado.strip("-") or "na"


def _extraer_anio(fecha: str) -> str:
    if fecha and len(fecha) >= 4 and re.match(r"^\d{4}", fecha):
        return fecha[:4]
    return "desconocido"


def _extraer_periodo_mes(fecha: str) -> str:
    if fecha and len(fecha) >= 7 and re.match(r"^\d{4}-\d{2}", fecha):
        return fecha[:7]
    return "desconocido"


def preparar_q1_es(rdd_contribuciones, timestamp_idx: str):
    """Q1: Estadísticas por equipo desagregadas por (equipo, temporada, competicion)."""
    def mapear(item):
        equipo, contrib = item
        temporada = str(contrib.get("temporada", "desconocida"))
        competicion = str(contrib.get("competicion", "Primera División"))
        return (
            (equipo, temporada, competicion),
            {
                "PJ": 1,
                "victorias": 1 if contrib["resultado"] == "Victoria" else 0,
                "empates": 1 if contrib["resultado"] == "Empate" else 0,
                "derrotas": 1 if contrib["resultado"] == "Derrota" else 0,
            },
        )

    def reducir(a, b):
        return {
            "PJ": a["PJ"] + b["PJ"],
            "victorias": a["victorias"] + b["victorias"],
            "empates": a["empates"] + b["empates"],
            "derrotas": a["derrotas"] + b["derrotas"],
        }

    def formatear(item):
        (equipo, temporada, competicion), stats = item
        doc_id = f"q1_{slugify_id(temporada)}_{slugify_id(competicion)}_{slugify_id(equipo)}"
        return (
            doc_id,
            {
                "query_id": "Q1",
                "equipo": equipo,
                "temporada": temporada,
                "competicion": competicion,
                "PJ": stats["PJ"],
                "victorias": stats["victorias"],
                "empates": stats["empates"],
                "derrotas": stats["derrotas"],
                "timestamp_indexacion": timestamp_idx,
            },
        )

    return rdd_contribuciones.map(mapear).reduceByKey(reducir).map(formatear)


def preparar_q2_es(rdd_contribuciones, timestamp_idx: str):
    """Q2: Goles a favor, en contra y diferencia por (equipo, temporada, competicion)."""
    def mapear(item):
        equipo, contrib = item
        temporada = str(contrib.get("temporada", "desconocida"))
        competicion = str(contrib.get("competicion", "Primera División"))
        return (
            (equipo, temporada, competicion),
            {"GF": int(contrib["GF"]), "GC": int(contrib["GC"])},
        )

    def reducir(a, b):
        return {"GF": a["GF"] + b["GF"], "GC": a["GC"] + b["GC"]}

    def formatear(item):
        (equipo, temporada, competicion), stats = item
        doc_id = f"q2_{slugify_id(temporada)}_{slugify_id(competicion)}_{slugify_id(equipo)}"
        return (
            doc_id,
            {
                "query_id": "Q2",
                "equipo": equipo,
                "temporada": temporada,
                "competicion": competicion,
                "GF": stats["GF"],
                "GC": stats["GC"],
                "diferencia": stats["GF"] - stats["GC"],
                "timestamp_indexacion": timestamp_idx,
            },
        )

    return rdd_contribuciones.map(mapear).reduceByKey(reducir).map(formatear)


def preparar_q3_es(rdd_contribuciones, timestamp_idx: str):
    """Q3: Puntos acumulados y rendimiento por (equipo, temporada, competicion)."""
    def mapear(item):
        equipo, contrib = item
        temporada = str(contrib.get("temporada", "desconocida"))
        competicion = str(contrib.get("competicion", "Primera División"))
        return (
            (equipo, temporada, competicion),
            {
                "puntos": int(contrib["puntos"]),
                "PJ": 1,
                "victorias": 1 if contrib["resultado"] == "Victoria" else 0,
            },
        )

    def reducir(a, b):
        return {
            "puntos": a["puntos"] + b["puntos"],
            "PJ": a["PJ"] + b["PJ"],
            "victorias": a["victorias"] + b["victorias"],
        }

    def formatear(item):
        (equipo, temporada, competicion), stats = item
        pj = stats["PJ"]
        doc_id = f"q3_{slugify_id(temporada)}_{slugify_id(competicion)}_{slugify_id(equipo)}"
        return (
            doc_id,
            {
                "query_id": "Q3",
                "equipo": equipo,
                "temporada": temporada,
                "competicion": competicion,
                "puntos_acumulados": stats["puntos"],
                "PJ": pj,
                "victorias": stats["victorias"],
                "porcentaje_victorias": round(stats["victorias"] / pj * 100, 2) if pj > 0 else 0.0,
                "promedio_puntos_por_partido": round(stats["puntos"] / pj, 2) if pj > 0 else 0.0,
                "timestamp_indexacion": timestamp_idx,
            },
        )

    return rdd_contribuciones.map(mapear).reduceByKey(reducir).map(formatear)


def preparar_q4_es(rdd_partidos, timestamp_idx: str):
    """Q4: Distribución de resultados (Local, Visitante, Empate) por (temporada, competicion)."""
    def mapear(partido):
        temporada = str(partido.get("temporada", "desconocida"))
        competicion = str(partido.get("competicion", "Primera División"))
        gl = int(partido["goles_local"])
        gv = int(partido["goles_visitante"])
        return (
            (temporada, competicion),
            {
                "local_gana": 1 if gl > gv else 0,
                "visitante_gana": 1 if gl < gv else 0,
                "empates": 1 if gl == gv else 0,
                "total": 1,
            },
        )

    def reducir(a, b):
        return {
            "local_gana": a["local_gana"] + b["local_gana"],
            "visitante_gana": a["visitante_gana"] + b["visitante_gana"],
            "empates": a["empates"] + b["empates"],
            "total": a["total"] + b["total"],
        }

    def expandir_resultados(item):
        (temporada, competicion), stats = item
        total = stats["total"]
        categorias = [
            ("Victoria Local", stats["local_gana"]),
            ("Victoria Visitante", stats["visitante_gana"]),
            ("Empate", stats["empates"]),
        ]
        docs = []
        for tipo, cantidad in categorias:
            doc_id = f"q4_{slugify_id(temporada)}_{slugify_id(competicion)}_{slugify_id(tipo)}"
            docs.append((
                doc_id,
                {
                    "query_id": "Q4",
                    "temporada": temporada,
                    "competicion": competicion,
                    "tipo_resultado": tipo,
                    "partidos": cantidad,
                    "total_temporada": total,
                    "porcentaje_temporada": round(cantidad / total * 100, 2) if total > 0 else 0.0,
                    "timestamp_indexacion": timestamp_idx,
                },
            ))
        return docs

    return rdd_partidos.map(mapear).reduceByKey(reducir).flatMap(expandir_resultados)


def preparar_q5_es(rdd_partidos, timestamp_idx: str):
    """Q5: Promedio de goles por partido por (temporada, competicion)."""
    def mapear(partido):
        temporada = str(partido.get("temporada", "desconocida"))
        competicion = str(partido.get("competicion", "Primera División"))
        total_goles = int(partido["goles_local"]) + int(partido["goles_visitante"])
        return ((temporada, competicion), {"total_goles": total_goles, "partidos": 1})

    def reducir(a, b):
        return {
            "total_goles": a["total_goles"] + b["total_goles"],
            "partidos": a["partidos"] + b["partidos"],
        }

    def formatear(item):
        (temporada, competicion), stats = item
        partidos = stats["partidos"]
        doc_id = f"q5_{slugify_id(temporada)}_{slugify_id(competicion)}"
        return (
            doc_id,
            {
                "query_id": "Q5",
                "temporada": temporada,
                "competicion": competicion,
                "total_goles": stats["total_goles"],
                "partidos": partidos,
                "promedio_goles_por_partido": round(stats["total_goles"] / partidos, 2) if partidos > 0 else 0.0,
                "timestamp_indexacion": timestamp_idx,
            },
        )

    return rdd_partidos.map(mapear).reduceByKey(reducir).map(formatear)


def preparar_q6_es(rdd_partidos, timestamp_idx: str):
    """Q6: Partidos disputados por período (mes, año, temporada, competicion)."""
    def mapear(partido):
        fecha = str(partido.get("fecha", ""))
        periodo_mes = _extraer_periodo_mes(fecha)
        anio = _extraer_anio(fecha)
        temporada = str(partido.get("temporada", "desconocida"))
        competicion = str(partido.get("competicion", "Primera División"))
        return ((periodo_mes, anio, temporada, competicion), 1)

    def formatear(item):
        (periodo_mes, anio, temporada, competicion), count = item
        fecha_periodo = f"{periodo_mes}-01" if re.match(r"^\d{4}-\d{2}$", periodo_mes) else None
        doc_id = f"q6_{slugify_id(temporada)}_{slugify_id(competicion)}_{slugify_id(periodo_mes)}"
        return (
            doc_id,
            {
                "query_id": "Q6",
                "periodo_mes": periodo_mes,
                "fecha_periodo": fecha_periodo,
                "anio": anio,
                "temporada": temporada,
                "competicion": competicion,
                "partidos": count,
                "timestamp_indexacion": timestamp_idx,
            },
        )

    return rdd_partidos.map(mapear).reduceByKey(lambda a, b: a + b).map(formatear)


def preparar_q7_es(rdd_contribuciones, timestamp_idx: str):
    """Q7: Rendimiento ofensivo (goles anotados) por (equipo, temporada, competicion) con ranking."""
    def mapear(item):
        equipo, contrib = item
        temporada = str(contrib.get("temporada", "desconocida"))
        competicion = str(contrib.get("competicion", "Primera División"))
        return ((equipo, temporada, competicion), {"goles_a_favor": int(contrib["GF"]), "PJ": 1})

    def reducir(a, b):
        return {
            "goles_a_favor": a["goles_a_favor"] + b["goles_a_favor"],
            "PJ": a["PJ"] + b["PJ"],
        }

    def agrupar_por_temporada(item):
        (equipo, temporada, competicion), stats = item
        return ((temporada, competicion), (equipo, stats["goles_a_favor"], stats["PJ"]))

    def rankear_temporada(item):
        (temporada, competicion), registros = item
        ordenados = sorted(registros, key=lambda x: (-x[1], x[0]))
        docs = []
        for idx, (equipo, gf, pj) in enumerate(ordenados, start=1):
            doc_id = f"q7_{slugify_id(temporada)}_{slugify_id(competicion)}_{slugify_id(equipo)}"
            docs.append((
                doc_id,
                {
                    "query_id": "Q7",
                    "equipo": equipo,
                    "temporada": temporada,
                    "competicion": competicion,
                    "goles_a_favor": gf,
                    "PJ": pj,
                    "promedio_goles_equipo": round(gf / pj, 2) if pj > 0 else 0.0,
                    "posicion_temporada": idx,
                    "timestamp_indexacion": timestamp_idx,
                },
            ))
        return docs

    return (
        rdd_contribuciones
        .map(mapear)
        .reduceByKey(reducir)
        .map(agrupar_por_temporada)
        .groupByKey()
        .flatMap(rankear_temporada)
    )


def preparar_q8_es(rdd_partidos, top20_original: list, timestamp_idx: str):
    """Q8: Partidos con más goles preservando marcas Top 20 global y dimensiones de filtro."""
    top20_keys = {
        (
            str(m.get("fecha", "")),
            str(m.get("temporada", "")),
            m["equipo_local"],
            m["equipo_visitante"],
            int(m["goles_local"]),
            int(m["goles_visitante"]),
        )
        for m in top20_original
    }

    def mapear(partido):
        fecha_raw = str(partido.get("fecha", ""))
        temporada = str(partido.get("temporada", "desconocida"))
        competicion = str(partido.get("competicion", "Primera División"))
        local = partido["equipo_local"]
        visita = partido["equipo_visitante"]
        gl = int(partido["goles_local"])
        gv = int(partido["goles_visitante"])
        total_goles = gl + gv
        clave = (fecha_raw, temporada, local, visita, gl, gv)
        fecha_valida = fecha_raw if re.match(r"^\d{4}-\d{2}-\d{2}$", fecha_raw) else None
        doc_id = f"q8_{slugify_id(temporada)}_{slugify_id(fecha_raw)}_{slugify_id(local)}_vs_{slugify_id(visita)}"
        return (
            doc_id,
            {
                "query_id": "Q8",
                "fecha": fecha_valida,
                "fecha_str": fecha_raw,
                "anio": _extraer_anio(fecha_raw),
                "temporada": temporada,
                "competicion": competicion,
                "equipo_local": local,
                "equipo_visitante": visita,
                "equipo": [local, visita],
                "goles_local": gl,
                "goles_visitante": gv,
                "total_goles": total_goles,
                "marcador": f"{gl}-{gv}",
                "partido_resumen": f"[{temporada}] {fecha_raw} | {local} {gl}-{gv} {visita}",
                "es_top20_global": clave in top20_keys,
                "timestamp_indexacion": timestamp_idx,
            },
        )

    return rdd_partidos.map(mapear).sortBy(lambda x: x[1]["total_goles"], ascending=False)


def preparar_todas_para_elasticsearch(rdd_partidos, rdd_contribuciones, resultados_originales: dict) -> dict:
    """
    Prepara los 8 RDDs dimensionales listos para indexar en Elasticsearch.
    Retorna un diccionario {index_name: rdd_de_tuplas_(doc_id, doc)}.
    """
    timestamp_idx = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    top20_q8 = resultados_originales.get("Q8_partidos_con_mas_goles", [])

    return {
        INDICES_ES["Q1"]: preparar_q1_es(rdd_contribuciones, timestamp_idx),
        INDICES_ES["Q2"]: preparar_q2_es(rdd_contribuciones, timestamp_idx),
        INDICES_ES["Q3"]: preparar_q3_es(rdd_contribuciones, timestamp_idx),
        INDICES_ES["Q4"]: preparar_q4_es(rdd_partidos, timestamp_idx),
        INDICES_ES["Q5"]: preparar_q5_es(rdd_partidos, timestamp_idx),
        INDICES_ES["Q6"]: preparar_q6_es(rdd_partidos, timestamp_idx),
        INDICES_ES["Q7"]: preparar_q7_es(rdd_contribuciones, timestamp_idx),
        INDICES_ES["Q8"]: preparar_q8_es(rdd_partidos, top20_q8, timestamp_idx),
    }
