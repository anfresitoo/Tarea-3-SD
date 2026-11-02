"""
Generador de datos de respaldo para partidos de fútbol chileno.
Permite ejecutar pruebas y fallbacks en caso de requerir seed directo.
"""

import random
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

EQUIPOS = [
    "Colo Colo", "Universidad de Chile", "Universidad Católica",
    "Cobreloa", "Palestino", "Unión Española", "Audax Italiano",
    "O'Higgins", "Huachipato", "Everton de Viña del Mar",
    "Cobresal", "Deportes Iquique", "Unión La Calera",
    "Curicó Unido", "Deportes La Serena", "Santiago Wanderers",
    "Coquimbo Unido", "Ñublense", "Deportes Antofagasta",
    "Deportes Temuco", "Rangers", "San Luis de Quillota",
    "Deportes Melipilla", "Magallanes", "Deportes Copiapó",
    "Deportes Santa Cruz", "Barnechea"
]

EQUIPOS_POR_TEMPORADA = {
    "2024": EQUIPOS[:16],
    "2023": EQUIPOS[:16],
    "2022": EQUIPOS[:16],
    "2021": EQUIPOS[:16],
    "2020": EQUIPOS[:16],
    "2019": EQUIPOS[:16],
    "2018": EQUIPOS[1:17],
    "2017": EQUIPOS[2:18],
}


def generar_marcador() -> tuple:
    goles_posibles = [0, 0, 0, 1, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 4, 4, 5]
    return random.choice(goles_posibles), random.choice(goles_posibles)


def generar_temporada(temporada: str, equipos: list) -> list:
    partidos = []
    n = len(equipos)
    year = int(temporada)
    fecha_inicio = datetime(year, 2, 1)

    match_index = 0
    for i in range(n):
        for j in range(n):
            if i == j:
                continue

            goles_local, goles_visitante = generar_marcador()
            dias_offset = match_index * 2
            fecha = fecha_inicio + timedelta(days=dias_offset % 300)

            rand = random.random()
            if rand < 0.03:
                estado = "Suspendido"
                goles_local, goles_visitante = None, None
            elif rand < 0.05:
                estado = "Pendiente"
                goles_local, goles_visitante = None, None
            else:
                estado = "FT"

            partido = {
                "fecha": fecha.strftime('%Y-%m-%d'),
                "temporada": temporada,
                "competicion": "Primera División",
                "equipo_local": equipos[i],
                "equipo_visitante": equipos[j],
                "goles_local": goles_local,
                "goles_visitante": goles_visitante,
                "estado": estado,
            }
            partidos.append(partido)
            match_index += 1

    return partidos


def generar_dataset_completo(min_partidos: int = 1200) -> list:
    logger.info(f"Generando dataset de respaldo con mínimo {min_partidos} partidos...")
    all_partidos = []

    for temporada, equipos in EQUIPOS_POR_TEMPORADA.items():
        partidos = generar_temporada(temporada, equipos)
        all_partidos.extend(partidos)
        logger.info(f"Temporada {temporada}: {len(partidos)} partidos generados")

        if len(all_partidos) >= min_partidos:
            break

    random.shuffle(all_partidos)
    logger.info(f"Total de partidos generados: {len(all_partidos)}")
    return all_partidos
