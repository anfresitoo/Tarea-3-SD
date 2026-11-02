"""
8 Consultas Analíticas con Apache Spark RDD.
Cada consulta usa operaciones de transformación distribuida (map, filter, flatMap, reduceByKey, etc.)
"""

import logging

logger = logging.getLogger(__name__)


def q1_estadisticas_por_equipo(rdd_contribuciones):
    """
    Q1: Estadísticas por equipo — partidos disputados, victorias, empates y derrotas.
    Operaciones: map → reduceByKey
    """
    logger.info("Ejecutando Q1: Estadísticas por equipo")

    def mapear(item):
        equipo, contrib = item
        return (equipo, {
            "PJ": 1,
            "victorias": 1 if contrib["resultado"] == "Victoria" else 0,
            "empates": 1 if contrib["resultado"] == "Empate" else 0,
            "derrotas": 1 if contrib["resultado"] == "Derrota" else 0,
        })

    def reducir(a, b):
        return {
            "PJ": a["PJ"] + b["PJ"],
            "victorias": a["victorias"] + b["victorias"],
            "empates": a["empates"] + b["empates"],
            "derrotas": a["derrotas"] + b["derrotas"],
        }

    resultado = rdd_contribuciones.map(mapear).reduceByKey(reducir).collect()
    return [{"equipo": eq, **stats} for eq, stats in sorted(resultado, key=lambda x: x[1]["PJ"], reverse=True)]


def q2_goles_por_equipo(rdd_contribuciones):
    """
    Q2: Goles por equipo — goles a favor, en contra y diferencia de goles.
    Operaciones: map → reduceByKey → mapValues
    """
    logger.info("Ejecutando Q2: Goles por equipo")

    def mapear(item):
        equipo, contrib = item
        return (equipo, {"GF": contrib["GF"], "GC": contrib["GC"]})

    def reducir(a, b):
        return {"GF": a["GF"] + b["GF"], "GC": a["GC"] + b["GC"]}

    resultado = (rdd_contribuciones
                 .map(mapear)
                 .reduceByKey(reducir)
                 .mapValues(lambda v: {**v, "diferencia": v["GF"] - v["GC"]})
                 .collect())

    return [{"equipo": eq, **stats} for eq, stats in sorted(resultado, key=lambda x: x[1]["diferencia"], reverse=True)]


def q3_puntos_y_rendimiento(rdd_contribuciones):
    """
    Q3: Puntos y rendimiento — puntos acumulados, porcentaje de victorias y promedio de puntos por partido.
    Operaciones: map → reduceByKey → mapValues
    """
    logger.info("Ejecutando Q3: Puntos y rendimiento")

    def mapear(item):
        equipo, contrib = item
        return (equipo, {
            "puntos": contrib["puntos"],
            "PJ": 1,
            "victorias": 1 if contrib["resultado"] == "Victoria" else 0,
        })

    def reducir(a, b):
        return {
            "puntos": a["puntos"] + b["puntos"],
            "PJ": a["PJ"] + b["PJ"],
            "victorias": a["victorias"] + b["victorias"],
        }

    resultado = (rdd_contribuciones
                 .map(mapear)
                 .reduceByKey(reducir)
                 .mapValues(lambda v: {
                     "puntos_acumulados": v["puntos"],
                     "PJ": v["PJ"],
                     "porcentaje_victorias": round(v["victorias"] / v["PJ"] * 100, 2) if v["PJ"] > 0 else 0,
                     "promedio_puntos_por_partido": round(v["puntos"] / v["PJ"], 2) if v["PJ"] > 0 else 0,
                 })
                 .collect())

    return [{"equipo": eq, **stats} for eq, stats in sorted(resultado, key=lambda x: x[1]["puntos_acumulados"], reverse=True)]


def q4_distribucion_resultados(rdd_partidos):
    """
    Q4: Distribución de resultados — partidos ganados por local, por visitante, y empates.
    Operaciones: map → reduce
    """
    logger.info("Ejecutando Q4: Distribución de resultados")

    def mapear(partido):
        gl = partido["goles_local"]
        gv = partido["goles_visitante"]
        if gl > gv:
            return {"local_gana": 1, "visitante_gana": 0, "empates": 0, "total": 1}
        elif gl < gv:
            return {"local_gana": 0, "visitante_gana": 1, "empates": 0, "total": 1}
        else:
            return {"local_gana": 0, "visitante_gana": 0, "empates": 1, "total": 1}

    def reducir(a, b):
        return {
            "local_gana": a["local_gana"] + b["local_gana"],
            "visitante_gana": a["visitante_gana"] + b["visitante_gana"],
            "empates": a["empates"] + b["empates"],
            "total": a["total"] + b["total"],
        }

    resultado = rdd_partidos.map(mapear).reduce(reducir)
    resultado["pct_local"] = round(resultado["local_gana"] / resultado["total"] * 100, 2)
    resultado["pct_visitante"] = round(resultado["visitante_gana"] / resultado["total"] * 100, 2)
    resultado["pct_empate"] = round(resultado["empates"] / resultado["total"] * 100, 2)

    return resultado


def q5_promedio_goles(rdd_partidos):
    """
    Q5: Promedio de goles por partido.
    Operaciones: map → reduce
    """
    logger.info("Ejecutando Q5: Promedio de goles por partido")

    def mapear(partido):
        total_goles = partido["goles_local"] + partido["goles_visitante"]
        return {"total_goles": total_goles, "partidos": 1}

    def reducir(a, b):
        return {
            "total_goles": a["total_goles"] + b["total_goles"],
            "partidos": a["partidos"] + b["partidos"],
        }

    resultado = rdd_partidos.map(mapear).reduce(reducir)
    resultado["promedio_goles_por_partido"] = round(
        resultado["total_goles"] / resultado["partidos"], 2
    ) if resultado["partidos"] > 0 else 0

    return resultado


def q6_partidos_por_periodo(rdd_partidos):
    """
    Q6: Partidos por período — por mes, año y temporada.
    Operaciones: map → countByKey
    """
    logger.info("Ejecutando Q6: Partidos por período")

    # Por temporada
    por_temporada = (rdd_partidos
                     .map(lambda p: (p.get("temporada", "desconocida"), 1))
                     .reduceByKey(lambda a, b: a + b)
                     .collect())

    # Por año (extraído de la fecha)
    por_anio = (rdd_partidos
                .map(lambda p: (p.get("fecha", "")[:4] if p.get("fecha") else "desconocido", 1))
                .reduceByKey(lambda a, b: a + b)
                .collect())

    # Por mes
    por_mes = (rdd_partidos
               .map(lambda p: (p.get("fecha", "")[:7] if p.get("fecha") else "desconocido", 1))
               .reduceByKey(lambda a, b: a + b)
               .collect())

    return {
        "por_temporada": sorted([{"temporada": t, "partidos": c} for t, c in por_temporada], key=lambda x: x["temporada"]),
        "por_anio": sorted([{"anio": a, "partidos": c} for a, c in por_anio], key=lambda x: x["anio"]),
        "por_mes": sorted([{"mes": m, "partidos": c} for m, c in por_mes], key=lambda x: x["mes"]),
    }


def q7_rendimiento_ofensivo(rdd_contribuciones):
    """
    Q7: Rendimiento ofensivo — equipos con mayor cantidad de goles anotados.
    Operaciones: map → reduceByKey → sortBy
    """
    logger.info("Ejecutando Q7: Rendimiento ofensivo")

    resultado = (rdd_contribuciones
                 .map(lambda item: (item[0], item[1]["GF"]))
                 .reduceByKey(lambda a, b: a + b)
                 .sortBy(lambda x: x[1], ascending=False)
                 .collect())

    return [{"equipo": eq, "goles_a_favor": gf, "posicion": i + 1}
            for i, (eq, gf) in enumerate(resultado)]


def q8_partidos_con_mas_goles(rdd_partidos):
    """
    Q8: Partidos con más goles — encuentros con mayor cantidad de goles totales.
    Operaciones: map → sortBy → take
    """
    logger.info("Ejecutando Q8: Partidos con más goles")

    resultado = (rdd_partidos
                 .map(lambda p: {
                     "fecha": p.get("fecha", ""),
                     "temporada": p.get("temporada", ""),
                     "equipo_local": p["equipo_local"],
                     "equipo_visitante": p["equipo_visitante"],
                     "goles_local": p["goles_local"],
                     "goles_visitante": p["goles_visitante"],
                     "total_goles": p["goles_local"] + p["goles_visitante"],
                     "marcador": f"{p['goles_local']}-{p['goles_visitante']}"
                 })
                 .sortBy(lambda x: x["total_goles"], ascending=False)
                 .take(20))

    return resultado


def ejecutar_todas_las_consultas(rdd_partidos, rdd_contribuciones) -> dict:
    """
    Ejecuta las 8 consultas analíticas y retorna los resultados.
    """
    resultados = {}

    resultados["Q1_estadisticas_por_equipo"] = q1_estadisticas_por_equipo(rdd_contribuciones)
    resultados["Q2_goles_por_equipo"] = q2_goles_por_equipo(rdd_contribuciones)
    resultados["Q3_puntos_y_rendimiento"] = q3_puntos_y_rendimiento(rdd_contribuciones)
    resultados["Q4_distribucion_resultados"] = q4_distribucion_resultados(rdd_partidos)
    resultados["Q5_promedio_goles"] = q5_promedio_goles(rdd_partidos)
    resultados["Q6_partidos_por_periodo"] = q6_partidos_por_periodo(rdd_partidos)
    resultados["Q7_rendimiento_ofensivo"] = q7_rendimiento_ofensivo(rdd_contribuciones)
    resultados["Q8_partidos_con_mas_goles"] = q8_partidos_con_mas_goles(rdd_partidos)

    return resultados

