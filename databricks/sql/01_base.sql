CREATE EXTERNAL LOCATION IF NOT EXISTS ${ubicacion_lago}
  URL '${ruta_lago}'
  WITH (STORAGE CREDENTIAL ${credencial})
  COMMENT 'Contenedor lago en ADLS Gen2: almacenamiento administrado del catálogo del proyecto';
CREATE EXTERNAL LOCATION IF NOT EXISTS ${ubicacion_externa}
  URL '${ruta_aterrizaje}'
  WITH (STORAGE CREDENTIAL ${credencial})
  COMMENT 'Zona de aterrizaje en ADLS Gen2 donde Data Factory deja el seguimiento desde Cosmos DB';
CREATE CATALOG IF NOT EXISTS ${catalogo}
  MANAGED LOCATION '${ruta_lago}${catalogo}'
  COMMENT 'Delivery en Lima: réplica de Azure SQL, seguimiento desde Cosmos DB y capas silver y gold';
CREATE SCHEMA IF NOT EXISTS ${catalogo}.bronze COMMENT 'Réplica de Azure SQL con Lakeflow Connect y eventos crudos de seguimiento';
CREATE SCHEMA IF NOT EXISTS ${catalogo}.silver COMMENT 'Datos limpios, sin duplicados y enriquecidos';
CREATE SCHEMA IF NOT EXISTS ${catalogo}.gold COMMENT 'Indicadores para negocio y tablas gobernadas';
CREATE SCHEMA IF NOT EXISTS ${catalogo}.gobierno COMMENT 'Funciones de filtro de filas y máscaras de columna';
