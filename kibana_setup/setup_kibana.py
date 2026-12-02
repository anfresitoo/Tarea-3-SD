"""
Aprovisionamiento automático de Data Views, Visualizaciones Lens y Dashboards
con controles interactivos en Kibana 8.15 para las 8 consultas de Tarea 3.
"""

import os
import sys
import json
import time
import logging
import requests

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] KibanaSetup: %(message)s",
)
logger = logging.getLogger("KibanaSetup")

KIBANA_URL = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200").rstrip("/")
KBN_HEADERS = {
    "kbn-xsrf": "true",
    "Content-Type": "application/json",
}

DATA_VIEWS = [
    {"id": "dv-futbol-all", "title": "futbol_q*", "name": "Futbol Chileno - Todas (Q1-Q8)"},
    {"id": "dv-q1", "title": "futbol_q1_estadisticas", "name": "Q1 - Estadisticas por Equipo"},
    {"id": "dv-q2", "title": "futbol_q2_goles", "name": "Q2 - Goles por Equipo"},
    {"id": "dv-q3", "title": "futbol_q3_rendimiento", "name": "Q3 - Puntos y Rendimiento"},
    {"id": "dv-q4", "title": "futbol_q4_distribucion", "name": "Q4 - Distribucion de Resultados"},
    {"id": "dv-q5", "title": "futbol_q5_promedio_goles", "name": "Q5 - Promedio de Goles"},
    {"id": "dv-q6", "title": "futbol_q6_partidos_periodo", "name": "Q6 - Partidos por Periodo"},
    {"id": "dv-q7", "title": "futbol_q7_ofensivo", "name": "Q7 - Rendimiento Ofensivo"},
    {"id": "dv-q8", "title": "futbol_q8_mas_goles", "name": "Q8 - Partidos con Mas Goles"},
]


def esperar_kibana(max_intentos: int = 40, delay: int = 3) -> None:
    """Espera a que Kibana esté disponible."""
    logger.info(f"Esperando a Kibana en {KIBANA_URL}...")
    for intento in range(1, max_intentos + 1):
        try:
            r = requests.get(f"{KIBANA_URL}/api/status", timeout=5)
            if r.status_code == 200:
                level = r.json().get("status", {}).get("overall", {}).get("level")
                if level == "available":
                    logger.info("[OK] Kibana disponible y listo.")
                    return
                logger.info(f"Kibana aún inicializando (status={level})...")
        except Exception as e:
            logger.info(f"Intento {intento}/{max_intentos} esperando Kibana: {e}")
        time.sleep(delay)
    raise ConnectionError(f"Kibana no respondió en {KIBANA_URL}")


def configurar_ajustes_kibana() -> None:
    """
    Habilita courier:ignoreFilterIfFieldNotInIndex para que los filtros por
    'equipo' no vacíen paneles de liga global (Q4, Q5, Q6) que no tienen ese campo.
    """
    url = f"{KIBANA_URL}/api/kibana/settings"
    payload = {"changes": {"courier:ignoreFilterIfFieldNotInIndex": True}}
    r = requests.post(url, headers=KBN_HEADERS, json=payload, timeout=15)
    r.raise_for_status()
    logger.info("[OK] Ajuste 'courier:ignoreFilterIfFieldNotInIndex=true' configurado.")


def crear_data_views() -> None:
    """Crea o actualiza todas las Data Views requeridas en Kibana."""
    url = f"{KIBANA_URL}/api/data_views/data_view"
    for dv in DATA_VIEWS:
        payload = {
            "data_view": {
                "id": dv["id"],
                "title": dv["title"],
                "name": dv["name"],
            },
            "override": True,
        }
        r = requests.post(url, headers=KBN_HEADERS, json=payload, timeout=15)
        r.raise_for_status()
        logger.info(f"  [OK] Data View '{dv['id']}' -> {dv['title']}")


def _col_terms(field: str, label: str, size: int = 30, order_col: str = None, direction: str = "desc") -> dict:
    params = {
        "size": size,
        "orderBy": {"type": "column", "columnId": order_col} if order_col else {"type": "alphabetical", "fallback": True},
        "orderDirection": direction,
        "otherBucket": False,
        "missingBucket": False,
    }
    return {
        "label": label,
        "dataType": "string",
        "operationType": "terms",
        "isBucketed": True,
        "scale": "ordinal",
        "sourceField": field,
        "params": params,
    }


def _col_sum(field: str, label: str, decimals: int = 0) -> dict:
    return {
        "label": label,
        "dataType": "number",
        "operationType": "sum",
        "isBucketed": False,
        "scale": "ratio",
        "sourceField": field,
        "params": {
            "format": {"id": "number", "params": {"decimals": decimals}}
        },
    }


def _col_avg(field: str, label: str, decimals: int = 2) -> dict:
    return {
        "label": label,
        "dataType": "number",
        "operationType": "average",
        "isBucketed": False,
        "scale": "ratio",
        "sourceField": field,
        "params": {
            "format": {"id": "number", "params": {"decimals": decimals}}
        },
    }


def _col_last_value(field: str, label: str, data_type: str = "string") -> dict:
    return {
        "label": label,
        "dataType": data_type,
        "operationType": "last_value",
        "isBucketed": False,
        "scale": "ordinal",
        "sourceField": field,
        "params": {"sortField": "total_goles"},
    }


def _lens_obj(obj_id: str, title: str, dv_id: str, vis_type: str, columns: dict, column_order: list, layers: list, viz_extra: dict = None) -> dict:
    """Construye un Saved Object de tipo 'lens' compatible con Kibana 8.15."""
    viz_obj = {
        "preferredSeriesType": vis_type if vis_type in ("bar_stacked", "bar_horizontal_stacked", "bar", "bar_horizontal", "line", "pie", "donut") else None,
        "layers": layers,
    }
    if viz_extra:
        viz_obj.update(viz_extra)
    # Limpiar None
    viz_obj = {k: v for k, v in viz_obj.items() if v is not None}

    actual_vis_type = vis_type
    if vis_type in ("bar_stacked", "bar_horizontal_stacked", "bar", "bar_horizontal", "line"):
        actual_vis_type = "lnsXY"
    elif vis_type in ("pie", "donut"):
        actual_vis_type = "lnsPie"

    state = {
        "visualization": viz_obj,
        "query": {"query": "", "language": "kuery"},
        "filters": [],
        "datasourceStates": {
            "formBased": {
                "layers": {
                    "layer1": {
                        "columns": columns,
                        "columnOrder": column_order,
                        "incompleteColumns": {},
                        "sampling": 1,
                    }
                }
            },
            "indexpattern": {"layers": {}},
            "textBased": {"layers": {}},
        },
        "internalReferences": [],
        "adHocDataViews": {},
    }

    return {
        "type": "lens",
        "id": obj_id,
        "attributes": {
            "title": title,
            "visualizationType": actual_vis_type,
            "state": state,
        },
        "references": [
            {
                "type": "index-pattern",
                "id": dv_id,
                "name": "indexpattern-datasource-layer-layer1",
            }
        ],
    }


def construir_visualizaciones() -> list:
    objs = []

    # =========================================================
    # Q1: Estadísticas por equipo (PJ, Victorias, Empates, Derrotas)
    # =========================================================
    q1_cols = {
        "c_eq": _col_terms("equipo", "Equipo", size=30, order_col="c_pj", direction="desc"),
        "c_pj": _col_sum("PJ", "PJ"),
        "c_v": _col_sum("victorias", "Victorias"),
        "c_e": _col_sum("empates", "Empates"),
        "c_d": _col_sum("derrotas", "Derrotas"),
    }
    objs.append(_lens_obj(
        "vis-q1-barras",
        "Q1 - Victorias, Empates y Derrotas por Equipo",
        "dv-q1",
        "bar_horizontal_stacked",
        q1_cols,
        ["c_eq", "c_pj", "c_v", "c_e", "c_d"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar_horizontal_stacked",
            "xAccessor": "c_eq",
            "accessors": ["c_v", "c_e", "c_d"],
        }],
        {
            "legend": {"isVisible": True, "position": "right"},
            "valueLabels": "hide",
            "axisTitlesVisibilitySettings": {"x": True, "y": True},
        },
    ))

    objs.append(_lens_obj(
        "vis-q1-tabla",
        "Q1 - Tabla de Estadisticas por Equipo (PJ, V, E, D)",
        "dv-q1",
        "lnsDatatable",
        q1_cols,
        ["c_eq", "c_pj", "c_v", "c_e", "c_d"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "columns": [
                {"columnId": "c_eq", "isTransposed": False},
                {"columnId": "c_pj", "isTransposed": False},
                {"columnId": "c_v", "isTransposed": False},
                {"columnId": "c_e", "isTransposed": False},
                {"columnId": "c_d", "isTransposed": False},
            ],
        }],
        {"sorting": {"columnId": "c_pj", "direction": "desc"}},
    ))

    # =========================================================
    # Q2: Goles por equipo (GF, GC, Diferencia)
    # =========================================================
    q2_cols = {
        "c_eq": _col_terms("equipo", "Equipo", size=30, order_col="c_dif", direction="desc"),
        "c_gf": _col_sum("GF", "Goles a Favor (GF)"),
        "c_gc": _col_sum("GC", "Goles en Contra (GC)"),
        "c_dif": _col_sum("diferencia", "Diferencia de Goles"),
    }
    objs.append(_lens_obj(
        "vis-q2-barras",
        "Q2 - Goles a Favor vs Goles en Contra por Equipo",
        "dv-q2",
        "bar",
        q2_cols,
        ["c_eq", "c_gf", "c_gc", "c_dif"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar",
            "xAccessor": "c_eq",
            "accessors": ["c_gf", "c_gc"],
        }],
        {"legend": {"isVisible": True, "position": "top"}},
    ))

    objs.append(_lens_obj(
        "vis-q2-tabla",
        "Q2 - Tabla de Goles y Diferencia por Equipo",
        "dv-q2",
        "lnsDatatable",
        q2_cols,
        ["c_eq", "c_gf", "c_gc", "c_dif"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "columns": [
                {"columnId": "c_eq", "isTransposed": False},
                {"columnId": "c_gf", "isTransposed": False},
                {"columnId": "c_gc", "isTransposed": False},
                {"columnId": "c_dif", "isTransposed": False},
            ],
        }],
        {"sorting": {"columnId": "c_dif", "direction": "desc"}},
    ))

    # =========================================================
    # Q3: Puntos y rendimiento (Puntos, % Victorias, Prom Pts/PJ)
    # =========================================================
    q3_cols = {
        "c_eq": _col_terms("equipo", "Equipo", size=30, order_col="c_pts", direction="desc"),
        "c_pts": _col_sum("puntos_acumulados", "Puntos Acumulados"),
        "c_pj": _col_sum("PJ", "PJ"),
        "c_vic": _col_sum("victorias", "Victorias"),
        "c_pct_v": _col_avg("porcentaje_victorias", "% Victorias", decimals=2),
        "c_prom": _col_avg("promedio_puntos_por_partido", "Prom. Pts/Partido", decimals=2),
    }
    objs.append(_lens_obj(
        "vis-q3-barras",
        "Q3 - Puntos Acumulados por Equipo",
        "dv-q3",
        "bar_horizontal",
        q3_cols,
        ["c_eq", "c_pts", "c_pj", "c_vic", "c_pct_v", "c_prom"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar_horizontal",
            "xAccessor": "c_eq",
            "accessors": ["c_pts"],
        }],
        {"legend": {"isVisible": False, "position": "right"}},
    ))

    objs.append(_lens_obj(
        "vis-q3-tabla",
        "Q3 - Tabla de Puntos y Rendimiento",
        "dv-q3",
        "lnsDatatable",
        q3_cols,
        ["c_eq", "c_pts", "c_pj", "c_vic", "c_pct_v", "c_prom"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "columns": [
                {"columnId": "c_eq", "isTransposed": False},
                {"columnId": "c_pts", "isTransposed": False},
                {"columnId": "c_pj", "isTransposed": False},
                {"columnId": "c_vic", "isTransposed": False},
                {"columnId": "c_pct_v", "isTransposed": False},
                {"columnId": "c_prom", "isTransposed": False},
            ],
        }],
        {"sorting": {"columnId": "c_pts", "direction": "desc"}},
    ))

    # =========================================================
    # Q4: Distribución de resultados (Local / Visitante / Empate)
    # =========================================================
    q4_cols = {
        "c_tipo": _col_terms("tipo_resultado", "Resultado", size=10, order_col="c_cnt", direction="desc"),
        "c_cnt": _col_sum("partidos", "Partidos"),
    }
    objs.append(_lens_obj(
        "vis-q4-donut",
        "Q4 - Distribucion de Resultados (Local / Visitante / Empate)",
        "dv-q4",
        "donut",
        q4_cols,
        ["c_tipo", "c_cnt"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "shape": "donut",
            "primaryGroups": ["c_tipo"],
            "metrics": ["c_cnt"],
            "numberDisplay": "percent",
            "categoryDisplay": "default",
            "legendDisplay": "default",
            "nestedLegend": False,
        }],
        {"shape": "donut"},
    ))

    # =========================================================
    # Q5: Promedio de goles por partido (KPI + Barras por temporada)
    # =========================================================
    q5_kpi_cols = {
        "c_prom_g": _col_avg("promedio_goles_por_partido", "Promedio de Goles / Partido", decimals=2),
        "c_tot_g": _col_sum("total_goles", "Total Goles Anotados"),
        "c_tot_p": _col_sum("partidos", "Partidos Analizados"),
    }
    objs.append(_lens_obj(
        "vis-q5-kpi",
        "Q5 - Promedio de Goles por Partido",
        "dv-q5",
        "lnsMetric",
        q5_kpi_cols,
        ["c_prom_g", "c_tot_g", "c_tot_p"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "metricAccessor": "c_prom_g",
            "secondaryMetricAccessor": "c_tot_g",
        }],
    ))

    q5_temp_cols = {
        "c_temp": _col_terms("temporada", "Temporada", size=20, direction="asc"),
        "c_prom_g": _col_avg("promedio_goles_por_partido", "Promedio Goles / Partido", decimals=2),
    }
    objs.append(_lens_obj(
        "vis-q5-temporada",
        "Q5 - Promedio de Goles por Temporada",
        "dv-q5",
        "bar",
        q5_temp_cols,
        ["c_temp", "c_prom_g"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar",
            "xAccessor": "c_temp",
            "accessors": ["c_prom_g"],
        }],
    ))

    # =========================================================
    # Q6: Partidos por período (Mes y Temporada)
    # =========================================================
    q6_mes_cols = {
        "c_mes": _col_terms("periodo_mes", "Periodo (Mes)", size=120, direction="asc"),
        "c_part": _col_sum("partidos", "Partidos Disputados"),
    }
    objs.append(_lens_obj(
        "vis-q6-linea-mes",
        "Q6 - Partidos Disputados por Mes",
        "dv-q6",
        "bar",
        q6_mes_cols,
        ["c_mes", "c_part"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar",
            "xAccessor": "c_mes",
            "accessors": ["c_part"],
        }],
    ))

    q6_temp_cols = {
        "c_temp": _col_terms("temporada", "Temporada", size=20, direction="asc"),
        "c_part": _col_sum("partidos", "Partidos Disputados"),
    }
    objs.append(_lens_obj(
        "vis-q6-temporada",
        "Q6 - Partidos Disputados por Temporada",
        "dv-q6",
        "bar",
        q6_temp_cols,
        ["c_temp", "c_part"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar",
            "xAccessor": "c_temp",
            "accessors": ["c_part"],
        }],
    ))

    # =========================================================
    # Q7: Rendimiento ofensivo (Top equipos goleadores)
    # =========================================================
    q7_cols = {
        "c_eq": _col_terms("equipo", "Equipo", size=30, order_col="c_gf", direction="desc"),
        "c_gf": _col_sum("goles_a_favor", "Goles Anotados (GF)"),
    }
    objs.append(_lens_obj(
        "vis-q7-ranking",
        "Q7 - Ranking Ofensivo por Equipo (Goles Anotados)",
        "dv-q7",
        "bar_horizontal",
        q7_cols,
        ["c_eq", "c_gf"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "seriesType": "bar_horizontal",
            "xAccessor": "c_eq",
            "accessors": ["c_gf"],
        }],
        {"legend": {"isVisible": False, "position": "right"}},
    ))

    # =========================================================
    # Q8: Partidos con más goles
    # =========================================================
    q8_cols = {
        "c_partido": _col_terms("partido_resumen", "Partido (Temporada | Fecha | Marcador)", size=20, order_col="c_tot", direction="desc"),
        "c_gl": _col_sum("goles_local", "Goles Local"),
        "c_gv": _col_sum("goles_visitante", "Goles Visita"),
        "c_tot": _col_sum("total_goles", "Total Goles"),
    }
    objs.append(_lens_obj(
        "vis-q8-tabla",
        "Q8 - Partidos con Mayor Cantidad de Goles",
        "dv-q8",
        "lnsDatatable",
        q8_cols,
        ["c_partido", "c_gl", "c_gv", "c_tot"],
        [{
            "layerId": "layer1",
            "layerType": "data",
            "columns": [
                {"columnId": "c_partido", "isTransposed": False},
                {"columnId": "c_gl", "isTransposed": False},
                {"columnId": "c_gv", "isTransposed": False},
                {"columnId": "c_tot", "isTransposed": False},
            ],
        }],
        {"sorting": {"columnId": "c_tot", "direction": "desc"}},
    ))

    return objs


def _control_panel(ctrl_id: str, dv_id: str, field_name: str, title: str, order: int, width: str = "medium") -> tuple:
    """Genera la configuración de un control desplegable nativo en Dashboards de Kibana 8.x."""
    panel = {
        "order": order,
        "width": width,
        "grow": True,
        "type": "optionsListControl",
        "explicitInput": {
            "id": ctrl_id,
            "dataViewId": dv_id,
            "fieldName": field_name,
            "title": title,
            "searchTechnique": "prefix",
            "singleSelect": False,
        },
    }
    ref = {
        "id": dv_id,
        "name": f"controlGroup_{ctrl_id}:optionsListDataView",
        "type": "index-pattern",
    }
    return panel, ref


def _dashboard_obj(dash_id: str, title: str, description: str, vis_specs: list, control_specs: list) -> dict:
    """
    Construye un Saved Object de Dashboard en Kibana 8.15 con paneles Lens y controles interactivos.
    vis_specs: lista de tuplas (vis_id, x, y, w, h)
    control_specs: lista de tuplas (ctrl_id, dv_id, field_name, label)
    """
    panels = []
    references = []

    for idx, (vis_id, x, y, w, h) in enumerate(vis_specs, start=1):
        panel_ref_name = f"panel_{idx}"
        panels.append({
            "version": "8.15.0",
            "type": "lens",
            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(idx)},
            "panelIndex": str(idx),
            "embeddableConfig": {"enhancements": {}},
            "panelRefName": panel_ref_name,
        })
        references.append({
            "name": panel_ref_name,
            "type": "lens",
            "id": vis_id,
        })

    control_panels = {}
    for order, (ctrl_id, dv_id, field_name, label) in enumerate(control_specs):
        panel, ref = _control_panel(ctrl_id, dv_id, field_name, label, order)
        control_panels[ctrl_id] = panel
        references.append(ref)

    return {
        "type": "dashboard",
        "id": dash_id,
        "attributes": {
            "title": title,
            "description": description,
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True, "syncTooltips": False, "hidePanelTitles": False}),
            "controlGroupInput": {
                "chainingSystem": "HIERARCHY",
                "controlStyle": "oneLine",
                "ignoreParentSettingsJSON": json.dumps({
                    "ignoreFilters": False,
                    "ignoreQuery": False,
                    "ignoreTimerange": False,
                    "ignoreValidations": False,
                }),
                "panelsJSON": json.dumps(control_panels),
            },
            "version": 1,
            "timeRestore": False,
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({
                    "query": {"query": "", "language": "kuery"},
                    "filter": [],
                })
            },
        },
        "references": references,
    }


def construir_dashboards() -> list:
    dash1 = _dashboard_obj(
        "dash-equipos",
        "Dashboard 1 - Rendimiento, Puntos y Goles por Equipo (Q1, Q2, Q3, Q7)",
        "Explora estadisticas, goles, puntos y rendimiento ofensivo por equipo y temporada.",
        vis_specs=[
            ("vis-q1-barras", 0, 0, 24, 15),
            ("vis-q1-tabla", 24, 0, 24, 15),
            ("vis-q2-barras", 0, 15, 24, 15),
            ("vis-q2-tabla", 24, 15, 24, 15),
            ("vis-q3-barras", 0, 30, 24, 15),
            ("vis-q3-tabla", 24, 30, 24, 15),
            ("vis-q7-ranking", 0, 45, 48, 15),
        ],
        control_specs=[
            ("ctrl-d1-temp", "dv-futbol-all", "temporada", "Temporada"),
            ("ctrl-d1-eq", "dv-futbol-all", "equipo", "Equipo"),
            ("ctrl-d1-comp", "dv-futbol-all", "competicion", "Competicion"),
        ],
    )

    dash2 = _dashboard_obj(
        "dash-liga-partidos",
        "Dashboard 2 - Resultados, Promedio de Goles, Periodos y Goleadas (Q4, Q5, Q6, Q8)",
        "Distribucion de resultados, promedio global, partidos por periodo y top goleadas.",
        vis_specs=[
            ("vis-q4-donut", 0, 0, 24, 14),
            ("vis-q5-kpi", 24, 0, 12, 14),
            ("vis-q5-temporada", 36, 0, 12, 14),
            ("vis-q6-linea-mes", 0, 14, 30, 15),
            ("vis-q6-temporada", 30, 14, 18, 15),
            ("vis-q8-tabla", 0, 29, 48, 18),
        ],
        control_specs=[
            ("ctrl-d2-temp", "dv-futbol-all", "temporada", "Temporada"),
            ("ctrl-d2-anio", "dv-q6", "anio", "Anio"),
            ("ctrl-d2-mes", "dv-q6", "periodo_mes", "Periodo (Mes)"),
            ("ctrl-d2-eq", "dv-futbol-all", "equipo", "Equipo"),
        ],
    )

    dash3 = _dashboard_obj(
        "dash-general-tarea3",
        "Dashboard General Tarea 3 - Futbol Chileno (Q1 a Q8)",
        "Vista consolidada con las 8 consultas analiticas de Spark indexadas en Elasticsearch.",
        vis_specs=[
            ("vis-q5-kpi", 0, 0, 14, 13),
            ("vis-q4-donut", 14, 0, 17, 13),
            ("vis-q6-temporada", 31, 0, 17, 13),
            ("vis-q1-barras", 0, 13, 24, 15),
            ("vis-q3-tabla", 24, 13, 24, 15),
            ("vis-q2-barras", 0, 28, 24, 15),
            ("vis-q7-ranking", 24, 28, 24, 15),
            ("vis-q6-linea-mes", 0, 43, 24, 15),
            ("vis-q8-tabla", 24, 43, 24, 15),
        ],
        control_specs=[
            ("ctrl-d3-temp", "dv-futbol-all", "temporada", "Temporada"),
            ("ctrl-d3-eq", "dv-futbol-all", "equipo", "Equipo"),
            ("ctrl-d3-comp", "dv-futbol-all", "competicion", "Competicion"),
        ],
    )

    return [dash1, dash2, dash3]


def importar_saved_objects(objetos: list) -> None:
    """Importa visualizaciones y dashboards vía /api/saved_objects/_bulk_create."""
    url = f"{KIBANA_URL}/api/saved_objects/_bulk_create?overwrite=true"
    r = requests.post(url, headers=KBN_HEADERS, json=objetos, timeout=30)
    if r.status_code >= 400:
        logger.error(f"Error HTTP {r.status_code} creando saved objects: {r.text}")
        r.raise_for_status()

    resp_data = r.json()
    saved = resp_data.get("saved_objects", [])
    errores = [o for o in saved if o.get("error")]
    if errores:
        for err in errores:
            logger.error(f"Error en objeto {err.get('type')}:{err.get('id')} -> {err.get('error')}")
        raise RuntimeError(f"Se produjeron {len(errores)} errores creando saved objects en Kibana.")

    logger.info(f"[OK] {len(saved)} objetos (visualizaciones y dashboards) creados/actualizados en Kibana.")


def main():
    logger.info("=" * 60)
    logger.info("  APROVISIONAMIENTO DE KIBANA - TAREA 3")
    logger.info("=" * 60)

    esperar_kibana()
    configurar_ajustes_kibana()
    crear_data_views()

    visualizaciones = construir_visualizaciones()
    dashboards = construir_dashboards()
    importar_saved_objects(visualizaciones + dashboards)

    print("\n" + "=" * 60)
    print("  Kibana aprovisionado exitosamente. Dashboards disponibles:")
    print("=" * 60)
    for d in dashboards:
        print(f"  - {d['attributes']['title']}")
        print(f"    URL: http://localhost:5601/app/dashboards#/view/{d['id']}")
    print("=" * 60)


if __name__ == "__main__":
    main()
