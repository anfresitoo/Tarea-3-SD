"""
Script de orquestación para la recolección de datos.
Ejecutar desde fuera de Docker para iniciar el scraping y almacenamiento en MongoDB.

Uso:
    python run_scraper.py [--seed] [--url URL]

    --seed   Usa datos generados como respaldo (no requiere Soccerway)
    --url    URL del scraper service (default: http://localhost:8001)
"""

import requests
import sys
import time
import json
import argparse


def main():
    parser = argparse.ArgumentParser(description="Orquestador de scraping - Tarea 2")
    parser.add_argument('--seed', action='store_true',
                        help='Usar datos de respaldo en vez de scraping real')
    parser.add_argument('--url', default='http://localhost:8001',
                        help='URL del scraper service')
    args = parser.parse_args()

    scraper_url = args.url
    use_seed = args.seed

    print("=" * 60)
    print("  Tarea 2 - Recolección de Datos de Fútbol Chileno")
    print("=" * 60)
    print(f"  Scraper URL: {scraper_url}")
    print(f"  Modo: {'Datos de respaldo (seed)' if use_seed else 'Scraping real (Soccerway)'}")
    print("=" * 60)

    # Verificar que el servicio está disponible
    print("\n[1/3] Verificando servicio scraper...")
    try:
        r = requests.get(f"{scraper_url}/docs", timeout=5)
        print(f"  ✓ Servicio disponible (status {r.status_code})")
    except Exception as e:
        print(f"  ✗ Servicio no disponible: {e}")
        print("  Asegúrate de que los contenedores estén corriendo: docker-compose up -d")
        sys.exit(1)

    # Ejecutar scraping y almacenamiento
    print(f"\n[2/3] Ejecutando {'generación de datos' if use_seed else 'scraping'}...")
    start = time.time()
    try:
        r = requests.post(
            f"{scraper_url}/api/scrape_and_store",
            params={"use_seed": str(use_seed).lower()},
            timeout=600  # 10 minutos máximo
        )
        r.raise_for_status()
        result = r.json()
        elapsed = time.time() - start

        print(f"  ✓ Completado en {elapsed:.1f} segundos")
        print(f"  Partidos recolectados:      {result.get('total_recolectados', 'N/A')}")
        print(f"  Insertados en MongoDB:       {result.get('insertados', 'N/A')}")
        print(f"  Duplicados omitidos:         {result.get('duplicados_omitidos', 'N/A')}")
        print(f"  Descartados por error:       {result.get('descartados_por_error', 'N/A')}")
        print(f"  Tiempo almacenamiento:       {result.get('tiempo_almacenamiento_s', 'N/A')}s")
        print(f"  Tiempo promedio/doc:         {result.get('tiempo_promedio_por_doc_ms', 'N/A')}ms")

    except requests.exceptions.Timeout:
        print("  ✗ Timeout: el scraping tardó más de 10 minutos")
        sys.exit(1)
    except Exception as e:
        print(f"  ✗ Error: {e}")
        sys.exit(1)

    # Verificar estadísticas finales
    print("\n[3/3] Verificando datos en MongoDB...")
    try:
        r = requests.get(f"{scraper_url}/api/stats", timeout=10)
        stats = r.json()
        print(f"  Total partidos:    {stats.get('total_partidos', 'N/A')}")
        print(f"  Finalizados (FT):  {stats.get('finalizados', 'N/A')}")
        print(f"  Pendientes:        {stats.get('pendientes', 'N/A')}")
        print(f"  Suspendidos:       {stats.get('suspendidos', 'N/A')}")
        print(f"  Temporadas:        {stats.get('temporadas', 'N/A')}")
        print(f"  Equipos únicos:    {stats.get('total_equipos', 'N/A')}")

        finalizados = stats.get('finalizados', 0)
        if finalizados >= 1000:
            print(f"\n  ✓ Se cumple el requisito mínimo de 1.000 partidos válidos ({finalizados} finalizados)")
        else:
            print(f"\n  ⚠ Solo hay {finalizados} partidos finalizados. Se requieren al menos 1.000.")
            print("    Ejecute nuevamente con --seed o ajuste las temporadas del scraper.")

        # Guardar estadísticas
        with open("scraping_stats.json", "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=2, ensure_ascii=False)
        print("  Stats guardadas en scraping_stats.json")

    except Exception as e:
        print(f"  ✗ Error obteniendo estadísticas: {e}")

    print("\n" + "=" * 60)
    print("  Recolección completada.")
    print("=" * 60)


if __name__ == "__main__":
    main()
