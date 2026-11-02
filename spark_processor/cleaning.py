"""
Módulo de limpieza y transformación distribuida con Apache Spark RDD.
Implementa validación, normalización, deduplicación y modelado de contribuciones.
"""

import logging

logger = logging.getLogger(__name__)

# Diccionario de normalización de nombres de equipos
# Mapea variaciones conocidas a un nombre canónico
NORMALIZACION_EQUIPOS = {
    # Universidad de Chile
    "U. de Chile": "Universidad de Chile",
    "U de Chile": "Universidad de Chile",
    "U.de Chile": "Universidad de Chile",
    "Univ. de Chile": "Universidad de Chile",
    "U. Chile": "Universidad de Chile",
    # Universidad Católica
    "U. Católica": "Universidad Católica",
    "U Católica": "Universidad Católica",
    "U. Catolica": "Universidad Católica",
    "U Catolica": "Universidad Católica",
    "UC": "Universidad Católica",
    "Univ. Católica": "Universidad Católica",
    # Everton
    "Everton": "Everton de Viña del Mar",
    "Everton de Vina del Mar": "Everton de Viña del Mar",
    "Everton Viña": "Everton de Viña del Mar",
    # O'Higgins
    "OHiggins": "O'Higgins",
    "O Higgins": "O'Higgins",
    "O'Higgins FC": "O'Higgins",
    # Otros
    "D. Iquique": "Deportes Iquique",
    "Dep. Iquique": "Deportes Iquique",
    "D. Antofagasta": "Deportes Antofagasta",
    "Dep. Antofagasta": "Deportes Antofagasta",
    "D. La Serena": "Deportes La Serena",
    "Dep. La Serena": "Deportes La Serena",
    "D. Temuco": "Deportes Temuco",
    "Dep. Temuco": "Deportes Temuco",
    "D. Copiapó": "Deportes Copiapó",
    "Dep. Copiapó": "Deportes Copiapó",
    "D. Copiapo": "Deportes Copiapó",
    "D. Melipilla": "Deportes Melipilla",
    "Dep. Melipilla": "Deportes Melipilla",
    "D. Santa Cruz": "Deportes Santa Cruz",
    "Dep. Santa Cruz": "Deportes Santa Cruz",
    "U. La Calera": "Unión La Calera",
    "Union La Calera": "Unión La Calera",
    "U. Española": "Unión Española",
    "Union Española": "Unión Española",
    "Union Espanola": "Unión Española",
    "U. Espanola": "Unión Española",
    "S. Wanderers": "Santiago Wanderers",
    "Stgo. Wanderers": "Santiago Wanderers",
    "Santiago Wanders": "Santiago Wanderers",
    "A. Italiano": "Audax Italiano",
    "S.L. Quillota": "San Luis de Quillota",
    "San Luis": "San Luis de Quillota",
    "Ñublense FC": "Ñublense",
    "Nublense": "Ñublense",
    "Curicó": "Curicó Unido",
    "Curico Unido": "Curicó Unido",
    "Coquimbo": "Coquimbo Unido",
}


def normalizar_nombre(nombre: str) -> str:
    """Normaliza el nombre de un equipo según el diccionario de variaciones."""
    nombre = nombre.strip()
    return NORMALIZACION_EQUIPOS.get(nombre, nombre)


def validar_campos(partido: dict) -> bool:
    """
    Valida que un partido tenga los campos esenciales.
    Retorna True si el registro es válido para procesamiento.
    """
    # Campos obligatorios: equipos participantes
    if not partido.get("equipo_local") or not partido.get("equipo_visitante"):
        return False
    # Debe tener temporada
    if not partido.get("temporada"):
        return False
    return True


def validar_resultado(partido: dict) -> bool:
    """
    Valida que un partido finalizado tenga goles válidos.
    Retorna True si los goles son consistentes.
    """
    if partido.get("estado") != "FT":
        return True  # No validar goles de partidos no finalizados

    gl = partido.get("goles_local")
    gv = partido.get("goles_visitante")

    # Goles deben ser enteros no negativos
    if gl is None or gv is None:
        return False
    if not isinstance(gl, (int, float)) or not isinstance(gv, (int, float)):
        return False
    if gl < 0 or gv < 0:
        return False
    return True


def es_finalizado(partido: dict) -> bool:
    """Retorna True si el partido tiene un resultado definitivo."""
    return partido.get("estado") == "FT"


def normalizar_partido(partido: dict) -> dict:
    """Aplica normalización de nombres y formato a un partido."""
    partido_norm = partido.copy()
    partido_norm["equipo_local"] = normalizar_nombre(partido.get("equipo_local", ""))
    partido_norm["equipo_visitante"] = normalizar_nombre(partido.get("equipo_visitante", ""))

    # Asegurar tipos numéricos para goles
    if partido_norm.get("goles_local") is not None:
        partido_norm["goles_local"] = int(partido_norm["goles_local"])
    if partido_norm.get("goles_visitante") is not None:
        partido_norm["goles_visitante"] = int(partido_norm["goles_visitante"])

    return partido_norm


def generar_clave_dedup(partido: dict) -> str:
    """Genera una clave única para identificar partidos duplicados."""
    return f"{partido.get('fecha', '')}|{partido['equipo_local']}|{partido['equipo_visitante']}|{partido.get('temporada', '')}"


def partido_a_contribuciones(partido: dict) -> list:
    """
    Transforma un partido finalizado en dos contribuciones estadísticas (una por equipo).

    Ejemplo: Colo Colo 2 - 1 U. de Chile genera:
      - (Colo Colo, {GF: 2, GC: 1, resultado: Victoria, puntos: 3, ...})
      - (U. de Chile, {GF: 1, GC: 2, resultado: Derrota, puntos: 0, ...})
    """
    gl = partido["goles_local"]
    gv = partido["goles_visitante"]
    temporada = partido.get("temporada", "desconocida")
    competicion = partido.get("competicion", "Primera División")
    fecha = partido.get("fecha", "")

    # Determinar resultado
    if gl > gv:
        res_local, res_visitante = "Victoria", "Derrota"
        pts_local, pts_visitante = 3, 0
    elif gl < gv:
        res_local, res_visitante = "Derrota", "Victoria"
        pts_local, pts_visitante = 0, 3
    else:
        res_local, res_visitante = "Empate", "Empate"
        pts_local, pts_visitante = 1, 1

    contribucion_local = (
        partido["equipo_local"],
        {
            "equipo": partido["equipo_local"],
            "GF": gl,
            "GC": gv,
            "resultado": res_local,
            "puntos": pts_local,
            "temporada": temporada,
            "competicion": competicion,
            "fecha": fecha,
            "es_local": True,
            "goles_total_partido": gl + gv,
            "rival": partido["equipo_visitante"],
        }
    )

    contribucion_visitante = (
        partido["equipo_visitante"],
        {
            "equipo": partido["equipo_visitante"],
            "GF": gv,
            "GC": gl,
            "resultado": res_visitante,
            "puntos": pts_visitante,
            "temporada": temporada,
            "competicion": competicion,
            "fecha": fecha,
            "es_local": False,
            "goles_total_partido": gl + gv,
            "rival": partido["equipo_local"],
        }
    )

    return [contribucion_local, contribucion_visitante]


def ejecutar_limpieza(sc, partidos_raw: list) -> tuple:
    """
    Ejecuta el pipeline completo de limpieza usando operaciones RDD.

    Args:
        sc: SparkContext
        partidos_raw: Lista de diccionarios con partidos crudos

    Returns:
        Tupla (rdd_limpio, rdd_contribuciones, stats)
        donde stats contiene los conteos de cada etapa
    """
    stats = {}

    # RDD inicial
    rdd_inicial = sc.parallelize(partidos_raw)
    stats["total_inicial"] = rdd_inicial.count()
    logger.info(f"[Limpieza] RDD inicial: {stats['total_inicial']} registros")

    # Paso 1: Validación de campos (filter)
    rdd_campos_validos = rdd_inicial.filter(validar_campos)
    stats["despues_validacion_campos"] = rdd_campos_validos.count()
    stats["descartados_campos"] = stats["total_inicial"] - stats["despues_validacion_campos"]
    logger.info(f"[Limpieza] Después de validar campos: {stats['despues_validacion_campos']} "
                f"(descartados: {stats['descartados_campos']})")

    # Paso 2: Normalización de nombres (map)
    rdd_normalizado = rdd_campos_validos.map(normalizar_partido)
    logger.info(f"[Limpieza] Nombres normalizados")

    # Paso 3: Tratamiento de duplicados (map + reduceByKey)
    rdd_con_clave = rdd_normalizado.map(lambda p: (generar_clave_dedup(p), p))
    rdd_sin_duplicados = rdd_con_clave.reduceByKey(lambda a, b: a).map(lambda x: x[1])
    stats["despues_deduplicacion"] = rdd_sin_duplicados.count()
    stats["duplicados_eliminados"] = stats["despues_validacion_campos"] - stats["despues_deduplicacion"]
    logger.info(f"[Limpieza] Después de deduplicar: {stats['despues_deduplicacion']} "
                f"(duplicados: {stats['duplicados_eliminados']})")

    # Paso 4: Validación de resultados (filter)
    rdd_resultados_validos = rdd_sin_duplicados.filter(validar_resultado)
    stats["despues_validacion_resultados"] = rdd_resultados_validos.count()
    stats["descartados_resultados"] = stats["despues_deduplicacion"] - stats["despues_validacion_resultados"]
    logger.info(f"[Limpieza] Después de validar resultados: {stats['despues_validacion_resultados']} "
                f"(descartados: {stats['descartados_resultados']})")

    # Paso 5: Filtrado de partidos finalizados (filter)
    rdd_finalizados = rdd_resultados_validos.filter(es_finalizado)
    stats["finalizados"] = rdd_finalizados.count()
    stats["no_finalizados"] = stats["despues_validacion_resultados"] - stats["finalizados"]
    logger.info(f"[Limpieza] Partidos finalizados: {stats['finalizados']} "
                f"(no finalizados: {stats['no_finalizados']})")

    # Paso 6: Modelado de contribuciones (flatMap)
    rdd_contribuciones = rdd_finalizados.flatMap(partido_a_contribuciones)
    stats["total_contribuciones"] = rdd_contribuciones.count()
    logger.info(f"[Limpieza] Contribuciones generadas: {stats['total_contribuciones']} "
                f"(2 por partido finalizado)")

    # Cache del RDD limpio para evitar re-ejecución del DAG
    rdd_finalizados.cache()
    rdd_contribuciones.cache()

    return rdd_finalizados, rdd_contribuciones, stats

