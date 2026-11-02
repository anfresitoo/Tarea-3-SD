// Inicialización de MongoDB para Tarea 2 - Procesamiento Distribuido de Datos
// Se crea la base de datos y las colecciones con índices para deduplicación

db = db.getSiblingDB('futbol_chileno');

// Colección de partidos crudos
db.createCollection('partidos');

// Índice único compuesto para evitar duplicados en re-ejecuciones
// Un partido se identifica unívocamente por: fecha + equipo local + equipo visitante + temporada
db.partidos.createIndex(
    { "fecha": 1, "equipo_local": 1, "equipo_visitante": 1, "temporada": 1 },
    { unique: true, name: "idx_partido_unico" }
);

// Índice por temporada para consultas filtradas
db.partidos.createIndex(
    { "temporada": 1 },
    { name: "idx_temporada" }
);

// Índice por estado para filtrar partidos finalizados
db.partidos.createIndex(
    { "estado": 1 },
    { name: "idx_estado" }
);

// Colección para resultados de Spark (separada de los datos crudos)
db.createCollection('resultados_spark');

print("✅ Base de datos 'futbol_chileno' inicializada con índices.");
