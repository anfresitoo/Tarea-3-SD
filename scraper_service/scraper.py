"""
Módulo de scraping para recolección masiva de partidos de fútbol chileno desde Soccerway.
Navega múltiples temporadas para obtener ≥1.000 partidos únicos.
"""

import requests
from bs4 import BeautifulSoup
import time
import logging
import re
from datetime import datetime

logger = logging.getLogger(__name__)

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'es-CL,es;q=0.9,en;q=0.8',
}

BASE_URL = "https://cl.soccerway.com"

# Temporadas conocidas de la Primera División de Chile en Soccerway
# Formato: (año, URL relativa de la temporada)
TEMPORADAS = [
    ("2024", "/national/chile/primera-division/2024/regular-season/"),
    ("2023", "/national/chile/primera-division/2023/regular-season/"),
    ("2022", "/national/chile/primera-division/2022/regular-season/"),
    ("2021", "/national/chile/primera-division/2021/regular-season/"),
    ("2020", "/national/chile/primera-division/2020/regular-season/"),
    ("2019", "/national/chile/primera-division/2019/regular-season/"),
    ("2018", "/national/chile/primera-division/2018/regular-season/"),
    ("2017", "/national/chile/primera-division/2017/regular-season/"),
    ("2016", "/national/chile/primera-division/2016/apertura/"),
    ("2016", "/national/chile/primera-division/2016/clausura/"),
]

REQUEST_DELAY = 1.5  # Segundos entre requests para no sobrecargar


def fetch_html(url: str, timeout: int = 10) -> str | None:
    """Realiza una petición HTTP con manejo de errores y delay."""
    try:
        logger.info(f"Fetching: {url}")
        response = requests.get(url, headers=HEADERS, timeout=timeout)
        response.raise_for_status()
        time.sleep(REQUEST_DELAY)
        return response.text
    except requests.exceptions.Timeout:
        logger.error(f"Timeout al acceder a {url}")
        return None
    except requests.exceptions.RequestException as e:
        logger.error(f"Error de red al acceder a {url}: {e}")
        return None


def parse_score(score_text: str) -> tuple:
    """Parsea un string de marcador como '2 - 1' y retorna (goles_local, goles_visitante)."""
    score_text = score_text.strip()
    match = re.match(r'(\d+)\s*-\s*(\d+)', score_text)
    if match:
        return int(match.group(1)), int(match.group(2))
    return None, None


def parse_date(date_text: str) -> str | None:
    """Parsea una fecha desde el formato de Soccerway."""
    date_text = date_text.strip()
    # Intentar varios formatos
    for fmt in ['%d/%m/%Y', '%d/%m/%y', '%Y-%m-%d', '%d-%m-%Y']:
        try:
            return datetime.strptime(date_text, fmt).strftime('%Y-%m-%d')
        except ValueError:
            continue
    return date_text if date_text else None


def scrape_temporada(temporada: str, url_relativa: str) -> list:
    """
    Scrapea todos los partidos de una temporada desde Soccerway.
    Retorna lista de diccionarios con datos de cada partido.
    """
    url = f"{BASE_URL}{url_relativa}"
    html = fetch_html(url)
    if not html:
        logger.warning(f"No se pudo obtener la página de la temporada {temporada}")
        return []

    soup = BeautifulSoup(html, 'html.parser')
    partidos = []

    # Buscar tablas de partidos en la página
    # Soccerway usa tablas con clase 'matches' o similar
    tables = soup.find_all('table', class_=re.compile(r'matches|results|table'))

    for table in tables:
        rows = table.find_all('tr')
        current_date = None

        for row in rows:
            # Detectar filas de fecha
            date_cell = row.find('td', class_=re.compile(r'date|round'))
            if date_cell and date_cell.get_text(strip=True):
                parsed = parse_date(date_cell.get_text(strip=True))
                if parsed:
                    current_date = parsed

            # Detectar filas de partido
            cells = row.find_all('td')
            if len(cells) < 3:
                continue

            # Intentar extraer equipos y marcador
            home_cell = row.find('td', class_=re.compile(r'team-a|home|team_a'))
            score_cell = row.find('td', class_=re.compile(r'score|result|vs'))
            away_cell = row.find('td', class_=re.compile(r'team-b|away|team_b'))

            if home_cell and score_cell and away_cell:
                equipo_local = home_cell.get_text(strip=True)
                equipo_visitante = away_cell.get_text(strip=True)
                score_text = score_cell.get_text(strip=True)

                if not equipo_local or not equipo_visitante:
                    continue

                goles_local, goles_visitante = parse_score(score_text)

                # Determinar estado
                if goles_local is not None and goles_visitante is not None:
                    estado = "FT"
                elif any(x in score_text.lower() for x in ['postp', 'susp', 'canc', 'abd']):
                    estado = "Suspendido"
                else:
                    estado = "Pendiente"

                partido = {
                    "fecha": current_date or "desconocida",
                    "temporada": temporada,
                    "competicion": "Primera División",
                    "equipo_local": equipo_local,
                    "equipo_visitante": equipo_visitante,
                    "goles_local": goles_local,
                    "goles_visitante": goles_visitante,
                    "estado": estado,
                }
                partidos.append(partido)

    # También intentar navegar a sub-páginas de rondas/jornadas
    round_links = soup.find_all('a', href=re.compile(r'/matches/'))
    visited = set()
    for link in round_links[:30]:  # Limitar a 30 sub-páginas por temporada
        href = link.get('href', '')
        if href in visited:
            continue
        visited.add(href)

        sub_url = f"{BASE_URL}{href}" if href.startswith('/') else href
        sub_html = fetch_html(sub_url)
        if not sub_html:
            continue

        sub_soup = BeautifulSoup(sub_html, 'html.parser')
        sub_tables = sub_soup.find_all('table', class_=re.compile(r'matches|results|table'))

        for table in sub_tables:
            rows = table.find_all('tr')
            sub_date = None
            for row in rows:
                date_cell = row.find('td', class_=re.compile(r'date|round'))
                if date_cell and date_cell.get_text(strip=True):
                    parsed = parse_date(date_cell.get_text(strip=True))
                    if parsed:
                        sub_date = parsed

                home_cell = row.find('td', class_=re.compile(r'team-a|home|team_a'))
                score_cell = row.find('td', class_=re.compile(r'score|result|vs'))
                away_cell = row.find('td', class_=re.compile(r'team-b|away|team_b'))

                if home_cell and score_cell and away_cell:
                    equipo_local = home_cell.get_text(strip=True)
                    equipo_visitante = away_cell.get_text(strip=True)
                    score_text = score_cell.get_text(strip=True)

                    if not equipo_local or not equipo_visitante:
                        continue

                    goles_local, goles_visitante = parse_score(score_text)

                    if goles_local is not None and goles_visitante is not None:
                        estado = "FT"
                    elif any(x in score_text.lower() for x in ['postp', 'susp', 'canc', 'abd']):
                        estado = "Suspendido"
                    else:
                        estado = "Pendiente"

                    partido = {
                        "fecha": sub_date or "desconocida",
                        "temporada": temporada,
                        "competicion": "Primera División",
                        "equipo_local": equipo_local,
                        "equipo_visitante": equipo_visitante,
                        "goles_local": goles_local,
                        "goles_visitante": goles_visitante,
                        "estado": estado,
                    }
                    partidos.append(partido)

    logger.info(f"Temporada {temporada}: {len(partidos)} partidos encontrados")
    return partidos


def scrape_all() -> list:
    """Scrapea todas las temporadas configuradas. Retorna todos los partidos."""
    all_partidos = []
    for temporada, url_rel in TEMPORADAS:
        logger.info(f"=== Scrapeando temporada {temporada} ===")
        partidos = scrape_temporada(temporada, url_rel)
        all_partidos.extend(partidos)
        logger.info(f"Total acumulado: {len(all_partidos)} partidos")

        if len(all_partidos) >= 1200:
            logger.info("Se alcanzó el objetivo de partidos. Deteniendo scraping.")
            break

    return all_partidos
