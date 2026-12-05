CREATE OR REPLACE TABLE ${catalogo}.gold.kpi_distrito_publico
  COMMENT 'Indicadores por distrito para compartir con un socio logístico; sin datos personales'
  AS SELECT * FROM ${catalogo}.gold.entregas_por_distrito;
DROP SHARE IF EXISTS lima_delivery_socios;
CREATE SHARE lima_delivery_socios COMMENT 'Indicadores de entrega por distrito para socios logísticos';
ALTER SHARE lima_delivery_socios ADD TABLE ${catalogo}.gold.kpi_distrito_publico;
CREATE RECIPIENT IF NOT EXISTS socio_logistica COMMENT 'Socio logístico externo, con open sharing';
GRANT SELECT ON SHARE lima_delivery_socios TO RECIPIENT socio_logistica;
