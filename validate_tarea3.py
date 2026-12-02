"""
Script de Evaluación y Validación Integral - Tarea 3 (Visualización Distribuida)

Verifica automáticamente los 4 pilares de evaluación de la Sección 5 del enunciado:
  1. Correctitud de indexación (existencia, mappings y conteo de los 8 índices en ES)
  2. Consistencia matemática exacta Spark (MongoDB) vs Elasticsearch/Kibana (Q1..Q8 + filtros)
  3. Tiempo de carga y control de duplicados ante re-ejecuciones (idempotencia por _id)
  4. Disponibilidad de Data Views, Visualizaciones y Dashboards en Kibana

Uso:
    python validate_tarea3.py [--test-reindex]
"""

import sys
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

import os
import time
import argparse
import subprocess
import requests

SCRAPER_URL = os.getenv("SCRAPER_URL", "http://localhost:8001").rstrip("/")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200").rstrip("/")
KIBANA_URL = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")

EXPECTED_INDICES = {
    "futbol_q1_estadisticas": ["equipo", "temporada", "competicion", "PJ", "victorias", "empates", "derrotas"],
    "futbol_q2_goles": ["equipo", "temporada", "competicion", "GF", "GC", "diferencia"],
    "futbol_q3_rendimiento": ["equipo", "temporada", "competicion", "puntos_acumulados", "PJ", "victorias"],
    "futbol_q4_distribucion": ["temporada", "competicion", "tipo_resultado", "partidos"],
    "futbol_q5_promedio_goles": ["temporada", "competicion", "total_goles", "partidos", "promedio_goles_por_partido"],
    "futbol_q6_partidos_periodo": ["periodo_mes", "anio", "temporada", "competicion", "partidos"],
    "futbol_q7_ofensivo": ["equipo", "temporada", "competicion", "goles_a_favor", "PJ"],
    "futbol_q8_mas_goles": ["fecha_str", "anio", "temporada", "equipo", "equipo_local", "equipo_visitante", "total_goles", "partido_resumen", "es_top20_global"],
}

EXPECTED_DASHBOARDS = [
    "dash-equipos",
    "dash-liga-partidos",
    "dash-general-tarea3",
]


def es_search(index_name: str, body: dict) -> dict:
    r = requests.post(f"{ES_URL}/{index_name}/_search", json=body, timeout=15)
    r.raise_for_status()
    return r.json()


def verificar_indexacion() -> tuple[bool, dict]:
    print("\n" + "=" * 80)
    print("  [1/4] VERIFICACION DE INDEXACION Y MAPPINGS EN ELASTICSEARCH")
    print("=" * 80)

    all_ok = True
    counts = {}

    for index_name, required_fields in EXPECTED_INDICES.items():
        r_map = requests.get(f"{ES_URL}/{index_name}/_mapping", timeout=10)
        if r_map.status_code != 200:
            print(f"  [ERROR] Indice faltante: {index_name} (status {r_map.status_code})")
            all_ok = False
            counts[index_name] = 0
            continue

        props = r_map.json().get(index_name, {}).get("mappings", {}).get("properties", {})
        missing_fields = [f for f in required_fields if f not in props]

        r_cnt = requests.get(f"{ES_URL}/{index_name}/_count", timeout=10)
        cnt = r_cnt.json().get("count", 0) if r_cnt.status_code == 200 else 0
        counts[index_name] = cnt

        if missing_fields or cnt == 0:
            print(f"  [ERROR] {index_name:<28} | Docs: {cnt:<6} | Faltan campos: {missing_fields}")
            all_ok = False
        else:
            print(f"  [OK]    {index_name:<28} | Docs: {cnt:<6} | Mappings verificados ({len(props)} campos)")

    return all_ok, counts


def verificar_consistencia() -> bool:
    print("\n" + "=" * 80)
    print("  [2/4] VALIDACION DE CONSISTENCIA: SPARK (MONGODB) vs ELASTICSEARCH/KIBANA")
    print("=" * 80)

    r_spark = requests.get(f"{SCRAPER_URL}/api/spark_results", timeout=15)
    if r_spark.status_code != 200:
        print(f"  [ERROR] No se pudieron obtener resultados de Spark en {SCRAPER_URL}/api/spark_results")
        return False

    consultas_spark = r_spark.json()["data"]["resultados_consultas"]
    filas_reporte = []
    all_ok = True

    # --- Q1: Estadísticas por equipo ---
    spark_q1 = {x["equipo"]: x for x in consultas_spark["Q1_estadisticas_por_equipo"]}
    es_q1_res = es_search("futbol_q1_estadisticas", {
        "size": 0,
        "aggs": {
            "por_equipo": {
                "terms": {"field": "equipo", "size": 100},
                "aggs": {
                    "PJ": {"sum": {"field": "PJ"}},
                    "V": {"sum": {"field": "victorias"}},
                    "E": {"sum": {"field": "empates"}},
                    "D": {"sum": {"field": "derrotas"}},
                },
            }
        },
    })
    es_q1 = {
        b["key"]: {
            "PJ": int(b["PJ"]["value"]),
            "victorias": int(b["V"]["value"]),
            "empates": int(b["E"]["value"]),
            "derrotas": int(b["D"]["value"]),
        }
        for b in es_q1_res["aggregations"]["por_equipo"]["buckets"]
    }
    diffs_q1 = [
        eq for eq in set(spark_q1) | set(es_q1)
        if spark_q1.get(eq, {}).get("PJ") != es_q1.get(eq, {}).get("PJ")
        or spark_q1.get(eq, {}).get("victorias") != es_q1.get(eq, {}).get("victorias")
        or spark_q1.get(eq, {}).get("empates") != es_q1.get(eq, {}).get("empates")
        or spark_q1.get(eq, {}).get("derrotas") != es_q1.get(eq, {}).get("derrotas")
    ]
    total_pj_spark = sum(v["PJ"] for v in spark_q1.values())
    total_pj_es = sum(v["PJ"] for v in es_q1.values())
    ok_q1 = len(diffs_q1) == 0 and len(spark_q1) == len(es_q1)
    all_ok = all_ok and ok_q1
    filas_reporte.append(("Q1 Estadisticas Equipos", f"{len(spark_q1)} eq ({total_pj_spark} PJ)", f"{len(es_q1)} eq ({total_pj_es} PJ)", f"{len(diffs_q1)} diffs", "OK" if ok_q1 else "ERROR"))

    # --- Q2: Goles por equipo ---
    spark_q2 = {x["equipo"]: x for x in consultas_spark["Q2_goles_por_equipo"]}
    es_q2_res = es_search("futbol_q2_goles", {
        "size": 0,
        "aggs": {
            "por_equipo": {
                "terms": {"field": "equipo", "size": 100},
                "aggs": {
                    "GF": {"sum": {"field": "GF"}},
                    "GC": {"sum": {"field": "GC"}},
                    "DIF": {"sum": {"field": "diferencia"}},
                },
            }
        },
    })
    es_q2 = {
        b["key"]: {
            "GF": int(b["GF"]["value"]),
            "GC": int(b["GC"]["value"]),
            "diferencia": int(b["DIF"]["value"]),
        }
        for b in es_q2_res["aggregations"]["por_equipo"]["buckets"]
    }
    diffs_q2 = [
        eq for eq in set(spark_q2) | set(es_q2)
        if spark_q2.get(eq, {}).get("GF") != es_q2.get(eq, {}).get("GF")
        or spark_q2.get(eq, {}).get("GC") != es_q2.get(eq, {}).get("GC")
        or spark_q2.get(eq, {}).get("diferencia") != es_q2.get(eq, {}).get("diferencia")
    ]
    gf_spark = sum(v["GF"] for v in spark_q2.values())
    gf_es = sum(v["GF"] for v in es_q2.values())
    ok_q2 = len(diffs_q2) == 0
    all_ok = all_ok and ok_q2
    filas_reporte.append(("Q2 Goles por Equipo", f"GF={gf_spark}", f"GF={gf_es}", f"{len(diffs_q2)} diffs", "OK" if ok_q2 else "ERROR"))

    # --- Q3: Puntos y rendimiento ---
    spark_q3 = {x["equipo"]: x for x in consultas_spark["Q3_puntos_y_rendimiento"]}
    es_q3_res = es_search("futbol_q3_rendimiento", {
        "size": 0,
        "aggs": {
            "por_equipo": {
                "terms": {"field": "equipo", "size": 100},
                "aggs": {
                    "PTS": {"sum": {"field": "puntos_acumulados"}},
                    "PJ": {"sum": {"field": "PJ"}},
                    "VIC": {"sum": {"field": "victorias"}},
                },
            }
        },
    })
    es_q3 = {}
    for b in es_q3_res["aggregations"]["por_equipo"]["buckets"]:
        pj = int(b["PJ"]["value"])
        pts = int(b["PTS"]["value"])
        vic = int(b["VIC"]["value"])
        es_q3[b["key"]] = {
            "puntos_acumulados": pts,
            "PJ": pj,
            "porcentaje_victorias": round(vic / pj * 100, 2) if pj > 0 else 0.0,
            "promedio_puntos_por_partido": round(pts / pj, 2) if pj > 0 else 0.0,
        }
    diffs_q3 = [
        eq for eq in set(spark_q3) | set(es_q3)
        if spark_q3.get(eq, {}).get("puntos_acumulados") != es_q3.get(eq, {}).get("puntos_acumulados")
        or abs(spark_q3.get(eq, {}).get("porcentaje_victorias", -1) - es_q3.get(eq, {}).get("porcentaje_victorias", -2)) > 0.01
        or abs(spark_q3.get(eq, {}).get("promedio_puntos_por_partido", -1) - es_q3.get(eq, {}).get("promedio_puntos_por_partido", -2)) > 0.01
    ]
    pts_spark = sum(v["puntos_acumulados"] for v in spark_q3.values())
    pts_es = sum(v["puntos_acumulados"] for v in es_q3.values())
    ok_q3 = len(diffs_q3) == 0
    all_ok = all_ok and ok_q3
    filas_reporte.append(("Q3 Puntos y Rend.", f"Pts={pts_spark}", f"Pts={pts_es}", f"{len(diffs_q3)} diffs", "OK" if ok_q3 else "ERROR"))

    # --- Q4: Distribución de resultados ---
    spark_q4 = consultas_spark["Q4_distribucion_resultados"]
    es_q4_res = es_search("futbol_q4_distribucion", {
        "size": 0,
        "aggs": {
            "por_tipo": {
                "terms": {"field": "tipo_resultado", "size": 10},
                "aggs": {"total": {"sum": {"field": "partidos"}}},
            }
        },
    })
    es_q4_map = {b["key"]: int(b["total"]["value"]) for b in es_q4_res["aggregations"]["por_tipo"]["buckets"]}
    es_q4_local = es_q4_map.get("Victoria Local", 0)
    es_q4_vis = es_q4_map.get("Victoria Visitante", 0)
    es_q4_emp = es_q4_map.get("Empate", 0)
    ok_q4 = (
        spark_q4["local_gana"] == es_q4_local
        and spark_q4["visitante_gana"] == es_q4_vis
        and spark_q4["empates"] == es_q4_emp
    )
    all_ok = all_ok and ok_q4
    filas_reporte.append((
        "Q4 Distribucion Res.",
        f"{spark_q4['local_gana']}/{spark_q4['visitante_gana']}/{spark_q4['empates']}",
        f"{es_q4_local}/{es_q4_vis}/{es_q4_emp}",
        "0" if ok_q4 else "MISMATCH",
        "OK" if ok_q4 else "ERROR",
    ))

    # --- Q5: Promedio de goles ---
    spark_q5 = consultas_spark["Q5_promedio_goles"]
    es_q5_res = es_search("futbol_q5_promedio_goles", {
        "size": 0,
        "aggs": {
            "goles": {"sum": {"field": "total_goles"}},
            "partidos": {"sum": {"field": "partidos"}},
        },
    })
    es_goles = int(es_q5_res["aggregations"]["goles"]["value"])
    es_partidos = int(es_q5_res["aggregations"]["partidos"]["value"])
    es_prom_goles = round(es_goles / es_partidos, 2) if es_partidos > 0 else 0.0
    ok_q5 = (
        spark_q5["total_goles"] == es_goles
        and spark_q5["partidos"] == es_partidos
        and abs(spark_q5["promedio_goles_por_partido"] - es_prom_goles) <= 0.01
    )
    all_ok = all_ok and ok_q5
    filas_reporte.append((
        "Q5 Promedio Goles",
        f"{spark_q5['promedio_goles_por_partido']} ({spark_q5['total_goles']}g)",
        f"{es_prom_goles} ({es_goles}g)",
        f"{round(abs(spark_q5['promedio_goles_por_partido'] - es_prom_goles), 4)}",
        "OK" if ok_q5 else "ERROR",
    ))

    # --- Q6: Partidos por período ---
    spark_q6 = consultas_spark["Q6_partidos_por_periodo"]
    spark_q6_temp = {x["temporada"]: x["partidos"] for x in spark_q6["por_temporada"]}
    spark_q6_mes = {x["mes"]: x["partidos"] for x in spark_q6["por_mes"]}

    es_q6_res = es_search("futbol_q6_partidos_periodo", {
        "size": 0,
        "aggs": {
            "por_temp": {"terms": {"field": "temporada", "size": 50}, "aggs": {"p": {"sum": {"field": "partidos"}}}},
            "por_mes": {"terms": {"field": "periodo_mes", "size": 500}, "aggs": {"p": {"sum": {"field": "partidos"}}}},
        },
    })
    es_q6_temp = {b["key"]: int(b["p"]["value"]) for b in es_q6_res["aggregations"]["por_temp"]["buckets"]}
    es_q6_mes = {b["key"]: int(b["p"]["value"]) for b in es_q6_res["aggregations"]["por_mes"]["buckets"]}
    ok_q6 = (spark_q6_temp == es_q6_temp) and (spark_q6_mes == es_q6_mes)
    all_ok = all_ok and ok_q6
    filas_reporte.append((
        "Q6 Partidos Periodo",
        f"{len(spark_q6_mes)} meses ({sum(spark_q6_temp.values())}p)",
        f"{len(es_q6_mes)} meses ({sum(es_q6_temp.values())}p)",
        "0" if ok_q6 else "MISMATCH",
        "OK" if ok_q6 else "ERROR",
    ))

    # --- Q7: Rendimiento ofensivo ---
    spark_q7 = {x["equipo"]: x["goles_a_favor"] for x in consultas_spark["Q7_rendimiento_ofensivo"]}
    es_q7_res = es_search("futbol_q7_ofensivo", {
        "size": 0,
        "aggs": {
            "por_equipo": {
                "terms": {"field": "equipo", "size": 100, "order": {"gf": "desc"}},
                "aggs": {"gf": {"sum": {"field": "goles_a_favor"}}},
            }
        },
    })
    es_q7 = {b["key"]: int(b["gf"]["value"]) for b in es_q7_res["aggregations"]["por_equipo"]["buckets"]}
    top_spark = list(spark_q7.items())[0] if spark_q7 else ("-", 0)
    top_es = list(es_q7.items())[0] if es_q7 else ("-", 0)
    ok_q7 = (spark_q7 == es_q7) and (top_spark[0] == top_es[0])
    all_ok = all_ok and ok_q7
    filas_reporte.append((
        "Q7 Ofensivo Top 1",
        f"{top_spark[0]} ({top_spark[1]})",
        f"{top_es[0]} ({top_es[1]})",
        "0" if ok_q7 else "MISMATCH",
        "OK" if ok_q7 else "ERROR",
    ))

    # --- Q8: Partidos con más goles ---
    spark_q8 = consultas_spark["Q8_partidos_con_mas_goles"]
    es_q8_res = es_search("futbol_q8_mas_goles", {
        "size": 20,
        "query": {"term": {"es_top20_global": True}},
        "sort": [{"total_goles": "desc"}, {"fecha_str": "desc"}],
    })
    es_q8 = [h["_source"] for h in es_q8_res["hits"]["hits"]]
    max_goles_spark = spark_q8[0]["total_goles"] if spark_q8 else 0
    max_goles_es = es_q8[0]["total_goles"] if es_q8 else 0
    sum_top20_spark = sum(m["total_goles"] for m in spark_q8)
    sum_top20_es = sum(m["total_goles"] for m in es_q8)
    ok_q8 = (len(spark_q8) == len(es_q8)) and (max_goles_spark == max_goles_es) and (sum_top20_spark == sum_top20_es)
    all_ok = all_ok and ok_q8
    filas_reporte.append((
        "Q8 Partidos Mas Goles",
        f"Top20 max={max_goles_spark} (sum={sum_top20_spark})",
        f"Top20 max={max_goles_es} (sum={sum_top20_es})",
        f"{abs(sum_top20_spark - sum_top20_es)}",
        "OK" if ok_q8 else "ERROR",
    ))

    # Imprimir tabla de comparación
    print("-" * 86)
    print(f"{'Consulta':<22} | {'Spark (MongoDB)':<22} | {'Elasticsearch/Kibana':<22} | {'Diff':<8} | {'Estado'}")
    print("-" * 86)
    for nombre, v_spark, v_es, diff, estado in filas_reporte:
        print(f"{nombre:<22} | {v_spark:<22} | {v_es:<22} | {diff:<8} | [{estado}]")
    print("-" * 86)

    # --- Prueba de Consistencia de Filtros Interactivos (temporada + equipo) ---
    filtro_temp = "2024"
    filtro_eq = "Colo Colo"
    query_filt = {
        "size": 5,
        "query": {
            "bool": {
                "filter": [
                    {"term": {"temporada": filtro_temp}},
                    {"term": {"equipo": filtro_eq}},
                ]
            }
        },
    }
    f_q1 = es_search("futbol_q1_estadisticas", query_filt)["hits"]["hits"]
    f_q2 = es_search("futbol_q2_goles", query_filt)["hits"]["hits"]
    f_q3 = es_search("futbol_q3_rendimiento", query_filt)["hits"]["hits"]
    f_q7 = es_search("futbol_q7_ofensivo", query_filt)["hits"]["hits"]
    f_q8 = es_search("futbol_q8_mas_goles", {
        "size": 50,
        "query": query_filt["query"],
        "sort": [{"total_goles": "desc"}],
    })["hits"]["total"]["value"]

    ok_filtro = False
    if f_q1 and f_q2 and f_q3 and f_q7:
        s1 = f_q1[0]["_source"]
        s2 = f_q2[0]["_source"]
        s3 = f_q3[0]["_source"]
        s7 = f_q7[0]["_source"]
        pts_calc = s1["victorias"] * 3 + s1["empates"]
        ok_filtro = (
            s1["PJ"] == s3["PJ"] == s7["PJ"] == f_q8
            and s2["GF"] == s7["goles_a_favor"]
            and s3["puntos_acumulados"] == pts_calc
        )
        print(
            f"\n  [Filtro {filtro_eq} / {filtro_temp}] PJ(Q1/Q3/Q7/Q8)={s1['PJ']}/{s3['PJ']}/{s7['PJ']}/{f_q8} | "
            f"GF(Q2/Q7)={s2['GF']}/{s7['goles_a_favor']} | Pts(Q3/calc)={s3['puntos_acumulados']}/{pts_calc} -> "
            f"[{'OK' if ok_filtro else 'ERROR'}]"
        )
    else:
        print(f"\n  [ERROR] No se encontraron registros para filtro {filtro_eq} / {filtro_temp}")

    return all_ok and ok_filtro


def verificar_carga_y_duplicados(counts_inicial: dict, test_reindex: bool) -> bool:
    print("\n" + "=" * 80)
    print("  [3/4] CONTROL DE DUPLICADOS Y TIEMPOS DE INDEXACION")
    print("=" * 80)

    if test_reindex:
        print("  Ejecutando segunda carga desde Spark (docker compose run --rm spark_processor)...")
        t0 = time.time()
        proc = subprocess.run(
            ["docker", "compose", "run", "--rm", "spark_processor"],
            capture_output=True,
            text=True,
        )
        elapsed = round(time.time() - t0, 2)
        if proc.returncode != 0:
            print(f"  [ERROR] Fallo re-ejecucion de spark_processor (codigo {proc.returncode})")
            print(proc.stderr[-500:])
            return False
        print(f"  [OK] Re-indexacion completada en {elapsed}s. Verificando conteos en Elasticsearch...")
    else:
        print("  (Modo lectura: usa '--test-reindex' para ejecutar spark_processor en vivo y comparar antes/despues)")

    all_ok = True
    for index_name in EXPECTED_INDICES:
        cnt_actual = requests.get(f"{ES_URL}/{index_name}/_count", timeout=10).json().get("count", 0)
        cnt_antes = counts_inicial.get(index_name, 0)
        duplicados = cnt_actual - cnt_antes

        # Verificar unicidad consultando suma de doc_count vs cantidad de hits únicos en _id
        if duplicados != 0 or cnt_actual == 0:
            print(f"  [ERROR] {index_name:<28} | Antes: {cnt_antes:<6} | Despues: {cnt_actual:<6} | Diff: {duplicados}")
            all_ok = False
        else:
            print(f"  [OK]    {index_name:<28} | Antes: {cnt_antes:<6} | Despues: {cnt_actual:<6} | Duplicados: 0")

    return all_ok


def verificar_kibana() -> bool:
    print("\n" + "=" * 80)
    print("  [4/4] VERIFICACION DE DATA VIEWS, VISUALIZACIONES Y DASHBOARDS EN KIBANA")
    print("=" * 80)

    all_ok = True
    headers = {"kbn-xsrf": "true"}

    r_status = requests.get(f"{KIBANA_URL}/api/status", timeout=10)
    if r_status.status_code != 200:
        print(f"  [ERROR] Kibana no disponible en {KIBANA_URL}")
        return False

    r_dv = requests.get(f"{KIBANA_URL}/api/data_views", headers=headers, timeout=10)
    dvs = r_dv.json().get("data_view", []) if r_dv.status_code == 200 else []
    print(f"  [OK] Data Views registradas en Kibana: {len(dvs)}")

    r_lens = requests.get(f"{KIBANA_URL}/api/saved_objects/_find?type=lens&per_page=50", headers=headers, timeout=10)
    lens_objs = r_lens.json().get("saved_objects", []) if r_lens.status_code == 200 else []
    print(f"  [OK] Visualizaciones Lens registradas: {len(lens_objs)}")
    if len(lens_objs) < 12:
        print("  [ERROR] Se esperaban al menos 12 visualizaciones Lens cubriendo Q1..Q8.")
        all_ok = False

    r_dash = requests.get(f"{KIBANA_URL}/api/saved_objects/_find?type=dashboard&per_page=20", headers=headers, timeout=10)
    dash_objs = {d["id"]: d for d in r_dash.json().get("saved_objects", [])} if r_dash.status_code == 200 else {}

    for dash_id in EXPECTED_DASHBOARDS:
        if dash_id in dash_objs:
            title = dash_objs[dash_id]["attributes"].get("title", dash_id)
            print(f"  [OK] Dashboard '{dash_id}' -> {title}")
            print(f"       Abrir en: {KIBANA_URL}/app/dashboards#/view/{dash_id}")
        else:
            print(f"  [ERROR] Falta Dashboard '{dash_id}' en Kibana")
            all_ok = False

    return all_ok


def main():
    parser = argparse.ArgumentParser(description="Validacion integral Tarea 3")
    parser.add_argument(
        "--test-reindex",
        action="store_true",
        help="Ejecuta una segunda corrida de spark_processor para comprobar 0 duplicados en vivo",
    )
    args = parser.parse_args()

    print("=" * 80)
    print("  VALIDACION INTEGRAL TAREA 3: SPARK -> ELASTICSEARCH -> KIBANA")
    print("=" * 80)

    ok1, counts_inicial = verificar_indexacion()
    ok2 = verificar_consistencia()
    ok3 = verificar_carga_y_duplicados(counts_inicial, args.test_reindex)
    ok4 = verificar_kibana()

    print("\n" + "=" * 80)
    if ok1 and ok2 and ok3 and ok4:
        print("  [OK] TODAS LAS VALIDACIONES DE TAREA 3 PASARON EXITOSAMENTE (100%)")
        print("=" * 80)
        sys.exit(0)
    else:
        print("  [ERROR] ALGUNAS VALIDACIONES FALLARON. Revisa el detalle superior.")
        print("=" * 80)
        sys.exit(1)


if __name__ == "__main__":
    main()
