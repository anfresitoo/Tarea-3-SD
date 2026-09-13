# Tarea 1 - All you can Cache: Plataforma distribuida del fútbol Chileno

Este proyecto implementa una plataforma distribuida inspirada en sistemas deportivos de alta demanda, enfocada en la liga de Primera de Chile. El sistema utiliza una arquitectura orientada a microservicios e incorpora un caché distribuido para reducir la latencia y la carga hacia las fuentes de información externas.

## Arquitectura

El sistema está compuesto por los siguientes módulos containerizados:

1. **Generador de Tráfico (`traffic_generator`)**: Simula solicitudes de usuarios con distribuciones Uniforme y Zipf.
2. **Sistema de Caché (`cache_service` & `redis`)**: Evalúa las consultas y retorna respuestas en caché (hits) o delega la consulta al scraper (misses). Utiliza Redis para el almacenamiento temporal y soporta políticas de remoción (ej. LRU, LFU, FIFO) y TTL configurables.
3. **Scraper (`scraper_service`)**: Obtiene la información de fútbol procesando los datos para retornar información estructurada cuando ocurre un *cache miss*.
4. **Almacenamiento de Métricas (`metrics_service`)**: Registra métricas como hits, misses, latencia, throughput y errores para su posterior análisis.

## Requisitos

- [Docker](https://www.docker.com/) y Docker Compose instalados en el sistema.

## Despliegue y Ejecución

Para construir y levantar todos los servicios, ejecuta el siguiente comando en la raíz del proyecto:

```bash
docker-compose up --build
```

Esto levantará los siguientes contenedores:
- `redis_cache`: Base de datos en memoria para caché (puerto 6379).
- `cache_service`: API principal para recibir consultas (puerto 8000).
- `scraper_service`: Servicio de extracción de datos (puerto 8001).
- `metrics_service`: Servicio para registrar métricas (puerto 8002).
- `traffic_generator`: Generador automático de solicitudes que atacará el `cache_service`.

Para correr los servicios en segundo plano y ver el estado, puedes usar:
```bash
docker-compose up -d --build
```
Para ver los logs:
```bash
docker-compose logs -f
```

Para detener los servicios:
```bash
docker-compose down
```

## Tipos de Consultas Soportadas (Endpoints en `cache_service`)

- **Q1 (`/api/q1?equipo=...`)**: Próximos partidos de un equipo.
- **Q2 (`/api/q2?equipo=...`)**: Últimos partidos de un equipo.
- **Q3 (`/api/q3?equipo1=...&equipo2=...`)**: Historial de enfrentamientos entre dos equipos.
- **Q4 (`/api/q4?periodo=...`)**: Partidos de una fecha o periodo determinado.
- **Q5 (`/api/q5`)**: Tabla completa de posiciones de la Liga de Primera de Chile.

## Configuración del Sistema

- **Redis**: El archivo de configuración de Redis se encuentra en `redis_config/redis.conf`. Aquí se pueden modificar parámetros como `maxmemory` y `maxmemory-policy` para experimentar con distintos tamaños de caché (2MB, 5MB, 10MB) y políticas de remoción (allkeys-lru, allkeys-lfu, etc.).
- **TTL**: Configurado en la lógica del `cache_service`.
- **Tráfico**: Los parámetros de las distribuciones (Uniforme y Zipf) pueden modificarse en el código del `traffic_generator`.

## Repositorio

- **GitLab**: [Inserta aquí el enlace a tu repositorio de GitLab]
