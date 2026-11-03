# Tarea 2 - Procesamiento Distribuido de Datos: Fútbol Chileno con Apache Spark y MongoDB

Este proyecto extiende la plataforma de fútbol chileno desarrollada en la Tarea 1 hacia un flujo de **procesamiento distribuido por lotes (batch processing)**. Integra recolección masiva desde Soccerway, almacenamiento persistente en **MongoDB** con deduplicación y análisis distribuido con **Apache Spark (PySpark RDD)**.

---

## 🏗️ Arquitectura del Sistema

```
                  ┌──────────────────────┐
                  │      Soccerway       │
                  │  (cl.soccerway.com)  │
                  └──────────┬───────────┘
                             │
                      [HTTP Scraping]
                             │
                             ▼
                  ┌──────────────────────┐
                  │   scraper_service    │
                  │   (FastAPI / 8001)   │
                  └──────────┬───────────┘
                             │
                     [Ingesta Masiva]
                     [Deduplicación]
                             │
                             ▼
                  ┌──────────────────────┐
                  │       MongoDB        │
                  │   (Puerto: 27017)    │
                  │ Colección: partidos  │
                  └──────────┬───────────┘
                             │
                     [Lectura Masiva]
                             │
                             ▼
                  ┌──────────────────────┐
                  │   spark_processor    │
                  │ (PySpark RDD Batch)  │
                  │                      │
                  │  1. Limpieza RDD     │
                  │  2. Contribuciones   │
                  │  3. 8 Consultas      │
                  │  4. Experimentos     │
                  └──────────┬───────────┘
                             │
                    [Salida Agregada]
                             │
                             ▼
                  ┌──────────────────────┐
                  │       MongoDB        │
                  │ Colecciones:         │
                  │  - resultados_spark  │
                  │  - resultados_exp... │
                  └──────────────────────┘
```

---

## 📦 Componentes Principales

1. **MongoDB (`mongodb`)**:
   - Capa de almacenamiento primario persistente (volumen `mongo_data`).
   - Colección `partidos`: Datos crudos con índice único compuesto `(fecha, equipo_local, equipo_visitante, temporada)` para deduplicación idempotente.
   - Colección `resultados_spark`: Almacena los resultados agregados calculados por Spark de forma independiente.
   - Colección `resultados_experimentos`: Guarda las métricas de rendimiento y tablas consolidadas de las mediciones experimentales.

2. **Scraper Service (`scraper_service`)**:
   - Navegación automatizada a través de múltiples temporadas históricas (2016–2024) de la Primera División de Chile.
   - Parser estructurado con BeautifulSoup y manejo de rate limiting.
   - Generador de datos sintéticos de respaldo (`seed_data.py`) para entornos con restricción de red externa.
   - Endpoints `/api/scrape_and_store`, `/api/stats` y `/api/partidos`.

3. **Spark Processor (`spark_processor`)**:
   - Procesador distribuido basado en PySpark 3.5 sobre RDDs de bajo nivel (`map`, `filter`, `flatMap`, `reduceByKey`, `sortBy`, `take`).
   - Pipeline de limpieza en 6 etapas con reporte de métricas antes y después.
   - Transformación de encuentros en pares clave-valor de contribuciones por equipo (`flatMap`).
   - Caching en memoria RAM (`rdd.cache()`) para evitar re-cómputo del grafo DAG.
   - Ejecución de las 8 consultas analíticas obligatorias.
   - Batería de experimentos de escalamiento (Volumen y Paralelismo).

---

## 📋 Requisitos Previos

- [Docker Desktop](https://www.docker.com/) o Docker Engine con Docker Compose (v2 o superior) iniciado y con permisos de ejecución.
- Si vas a ejecutar el script orquestador local `run_scraper.py`:
  - Python 3.10+
  - Librería `requests` (`pip install requests`)
  *(Nota: Si no deseas usar Python en tu máquina anfitriona, puedes ejecutar la ingesta directamente con `curl` sin instalar nada).*

---

## 🚀 Despliegue y Ejecución Paso a Paso

### 1. Clonar o Abrir el Repositorio

```bash
git clone https://gitlab.com/andres.labra/tarea-1-cache-distribuido.git
cd tarea-1-cache-distribuido
```

### 2. Construir e Iniciar la Infraestructura Base (MongoDB y Scraper)

> **Importante:** Utiliza la bandera `--build` para asegurar que las imágenes se compilen con todas las dependencias actualizadas:

```bash
docker compose up -d --build mongodb scraper_service
```

Verificar que ambos contenedores estén en estado `Up`:
```bash
docker compose ps
```

### 3. Ingesta de Datos (Mínimo 1.000 Partidos Válidos)

Elige una de las siguientes opciones para cargar los datos en MongoDB:

#### Opción A: Mediante el script orquestador en Python (Recomendada)
```bash
# Modo rápido garantizado (genera 1.200 partidos válidos de inmediato):
python run_scraper.py --seed

# O modo scraping en vivo contra Soccerway:
python run_scraper.py
```

#### Opción B: Mediante cURL / Navegador (Sin dependencias locales)
```bash
# Ingesta con datos de respaldo:
curl -X POST "http://localhost:8001/api/scrape_and_store?use_seed=true"

# O abrir en el navegador:
# http://localhost:8001/api/scrape_and_store?use_seed=true
```

Para verificar las estadísticas de los datos almacenados en MongoDB:
```bash
curl http://localhost:8001/api/stats
# O ingresar en el navegador a: http://localhost:8001/api/stats
```

### 4. Ejecutar el Procesador Spark y Batería de Experimentos

Una vez que MongoDB tiene los datos cargados, ejecuta el contenedor de Spark:

```bash
docker compose run --rm spark_processor
```

El procesador ejecutará automáticamente el flujo completo:
1. **Caso de prueba de referencia**: Validación matemática de las consultas contra cálculo manual.
2. **Medición de lectura masiva en MongoDB**: 3 repeticiones con cálculo de tiempo promedio total y por documento.
3. **Limpieza distribuida con Spark RDD**: Filtro de campos, normalización de clubes, deduplicación y modelado de contribuciones.
4. **Ejecución de las 8 consultas analíticas**: Cálculo distribuido y muestra en consola.
5. **Persistencia de resultados**: Guardado en la colección `resultados_spark` en MongoDB.
6. **Medición de escritura masiva en MongoDB**: 3 repeticiones en colección aislada.
7. **Experimento 1 (Escalamiento por Volumen)**: Evaluación de las 8 consultas sobre $N \approx 1.200$, $N/2 \approx 600$ y $N/4 \approx 300$ con 1 partición fija (3 repeticiones cada una).
8. **Experimento 2 (Escalamiento por Paralelismo)**: Evaluación de las 8 consultas sobre el dataset completo con 1, 2 y 4 particiones en memoria (3 repeticiones cada una).
9. **Consolidación**: Impresión de tablas comparativas en la terminal y exportación a `resultados_experimentos.json`.

---

## 🔍 Detalle de las 8 Consultas Analíticas (Spark RDD)

| Consulta | Descripción | Operaciones RDD Utilizadas |
|---|---|---|
| **Q1** | **Estadísticas por equipo**: PJ, Victorias, Empates y Derrotas | `map` $\to$ `reduceByKey` |
| **Q2** | **Goles por equipo**: Goles a favor (GF), Goles en contra (GC) y Diferencia | `map` $\to$ `reduceByKey` $\to$ `mapValues` |
| **Q3** | **Puntos y rendimiento**: Puntos acumulados, % Victorias y Promedio pts/partido | `map` $\to$ `reduceByKey` $\to$ `mapValues` |
| **Q4** | **Distribución de resultados**: % Victorias locales, visitantes y empates | `map` $\to$ `reduce` |
| **Q5** | **Promedio de goles**: Goles promedio por partido en el dataset | `map` $\to$ `reduce` |
| **Q6** | **Partidos por período**: Encuentros por temporada, año y mes | `map` $\to$ `reduceByKey` |
| **Q7** | **Rendimiento ofensivo**: Ranking de equipos ordenados por goles anotados | `map` $\to$ `reduceByKey` $\to$ `sortBy(desc)` |
| **Q8** | **Partidos con más goles**: Top 20 encuentros con mayor cantidad de goles | `map` $\to$ `sortBy(desc)` $\to$ `take(20)` |

---

## ⚙️ Reglas de Limpieza y Transformación

1. **Validación de campos**: Se descartan registros que carezcan de equipo local, visitante o temporada.
2. **Normalización de nombres**: Mapeo canónico para variaciones ortográficas (ej. *"U. de Chile"*, *"Univ. de Chile"* $\to$ *"Universidad de Chile"*).
3. **Deduplicación distribuida**: Agrupación por clave única `{fecha}|{local}|{visitante}|{temporada}` mediante `reduceByKey`.
4. **Validación de resultados**: Se verifica que los goles de partidos finalizados sean numéricos y $\ge 0$.
5. **Filtrado de estado**: Se separan los encuentros con resultado definitivo (`estado == "FT"`) de los pendientes o suspendidos.
6. **Modelado de contribuciones**: Cada partido finalizado se transforma con `flatMap` en dos registros independientes con métricas asignadas ($GF, GC, Resultado, Puntos$).
7. **Gestión de Memoria (`cache`)**: Se aplica `rdd.cache()` a los RDDs limpios para evitar que cada una de las 8 consultas re-ejecute el grafo DAG de transformaciones o re-lea desde MongoDB.

---

## 📊 Tablas de Resultados Experimentales Obtenidos

### Tabla 1: Rendimiento de E/S en MongoDB (3 repeticiones)
| Operación | Tiempo Promedio (s) | Por Documento (ms) |
|---|---|---|
| Escritura Masiva (`insert_many`) | 0.0282 s | 0.0247 ms |
| Lectura Masiva (`find`) | 0.0064 s | 0.0056 ms |

### Tabla 2: Experimento 1 - Escalamiento por Volumen (1 Partición)
| Consulta | $N \approx 1.200$ (ms) | $N/2 \approx 600$ (ms) | $N/4 \approx 300$ (ms) |
|---|---|---|---|
| **Q1: Estadísticas por equipo** | 351.23 | 311.78 | 300.10 |
| **Q2: Goles por equipo** | 234.43 | 212.95 | 200.06 |
| **Q3: Puntos y rendimiento** | 228.30 | 221.35 | 211.11 |
| **Q4: Distribución resultados** | 113.93 | 115.79 | 101.68 |
| **Q5: Promedio de goles** | 110.85 | 115.51 | 112.52 |
| **Q6: Partidos por período** | 685.94 | 668.46 | 662.03 |
| **Q7: Rendimiento ofensivo** | 220.37 | 211.09 | 202.79 |
| **Q8: Partidos con más goles** | 117.99 | 114.20 | 129.78 |

### Tabla 3: Experimento 2 - Escalamiento por Paralelismo (Dataset Completo)
| Consulta | 1 Partición (ms) | 2 Particiones (ms) | 4 Particiones (ms) |
|---|---|---|---|
| **Q1: Estadísticas por equipo** | 231.82 | 226.76 | 268.80 |
| **Q2: Goles por equipo** | 235.51 | 226.99 | 264.58 |
| **Q3: Puntos y rendimiento** | 227.11 | 251.90 | 291.97 |
| **Q4: Distribución resultados** | 108.80 | 120.39 | 143.34 |
| **Q5: Promedio de goles** | 105.54 | 127.15 | 142.82 |
| **Q6: Partidos por período** | 681.76 | 698.24 | 819.36 |
| **Q7: Rendimiento ofensivo** | 214.13 | 567.28 | 746.25 |
| **Q8: Partidos con más goles** | 135.76 | 459.80 | 534.69 |

---

## 🛠️ Preguntas Frecuentes y Solución de Problemas

1. **¿Qué hago si obtengo un error 404 al llamar a `/api/scrape_and_store`?**
   Reconstruye el contenedor para cargar los cambios de código:
   ```bash
   docker compose up -d --build scraper_service
   ```

2. **¿Cómo reinicio la base de datos de MongoDB desde cero?**
   Para limpiar los volúmenes de datos antiguos y empezar de nuevo:
   ```bash
   docker compose down -v
   docker compose up -d --build mongodb scraper_service
   ```

3. **¿Cómo compilar el informe técnico en PDF?**
   El código fuente LaTeX se encuentra en `informe/informe_tarea2.tex`. Puedes compilarlo con cualquier distribución de LaTeX (TeX Live, MiKTeX) o subirlo a [Overleaf](https://www.overleaf.com):
   ```bash
   cd informe
   pdflatex informe_tarea2.tex
   ```

---

## 🔄 Servicios Heredados de Tarea 1

Los servicios de la Tarea 1 (`redis`, `cache_service`, `metrics_service`, `traffic_generator`) se mantienen completamente disponibles bajo el perfil de Docker `tarea1`:

```bash
# Levantar el entorno de la Tarea 1 (Caché distribuido con Redis)
docker compose --profile tarea1 up --build
```

---

## 📁 Estructura del Repositorio

```
.
├── docker-compose.yml          # Definición de servicios (MongoDB, Scraper, Spark, Tarea 1)
├── run_scraper.py              # Script orquestador para recolección de partidos
├── mongo_init/
│   └── init.js                 # Script de inicialización de índices en MongoDB
├── scraper_service/
│   ├── Dockerfile
│   ├── main.py                 # API de recolección y persistencia en MongoDB
│   ├── scraper.py              # Lógica de scraping multi-temporada de Soccerway
│   ├── seed_data.py            # Generador de datos sintéticos realistas de respaldo
│   └── requirements.txt
├── spark_processor/
│   ├── Dockerfile              # Contenedor Spark con Python 3.11 y OpenJDK 21
│   ├── main.py                 # Orquestador del pipeline Spark y validaciones
│   ├── cleaning.py             # Limpieza, normalización y contribuciones RDD
│   ├── queries.py              # Implementación de las 8 consultas analíticas
│   ├── experiments.py          # Batería experimental de volumen y paralelismo
│   ├── seed_data.py            # Respaldo para ejecuciones independientes
│   └── requirements.txt
├── informe/
│   └── informe_tarea2.tex      # Plantilla y reporte técnico formal en LaTeX
├── cache_service/              # Servicio de Caché (Tarea 1)
├── metrics_service/            # Servicio de Métricas (Tarea 1)
├── traffic_generator/          # Generador de Tráfico (Tarea 1)
└── redis_config/               # Configuración Redis (Tarea 1)
```

---

## 👥 Autores y Repositorio

- **Repositorio GitLab**: [https://gitlab.com/andres.labra/tarea-1-cache-distribuido](https://gitlab.com/andres.labra/tarea-1-cache-distribuido)
- **Curso**: Sistemas Distribuidos 2026-1
