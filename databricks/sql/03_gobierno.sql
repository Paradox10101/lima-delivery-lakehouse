CREATE OR REPLACE FUNCTION ${catalogo}.gobierno.mascara_email(email STRING) RETURNS STRING
  RETURN CASE WHEN is_member('lectores_pii') THEN email ELSE concat(substr(email, 1, 2), '***@***') END;
CREATE OR REPLACE FUNCTION ${catalogo}.gobierno.mascara_telefono(telefono STRING) RETURNS STRING
  RETURN CASE WHEN is_member('lectores_pii') THEN telefono ELSE '***-***-***' END;
CREATE OR REPLACE FUNCTION ${catalogo}.gobierno.filtro_distrito(distrito STRING) RETURNS BOOLEAN
  RETURN is_member('analistas_lima') OR distrito IN ('Miraflores', 'San Isidro', 'Barranco');
CREATE OR REPLACE TABLE ${catalogo}.gold.clientes_contacto
  CLUSTER BY (distrito)
  COMMENT 'Contacto vigente de cada cliente: correo y teléfono enmascarados y filas filtradas por distrito'
  AS SELECT cliente_id, nombre, email, telefono, distrito, segmento
  FROM ${catalogo}.bronze.clientes
  WHERE __END_AT IS NULL;
ALTER TABLE ${catalogo}.gold.clientes_contacto ALTER COLUMN email SET MASK ${catalogo}.gobierno.mascara_email;
ALTER TABLE ${catalogo}.gold.clientes_contacto ALTER COLUMN telefono SET MASK ${catalogo}.gobierno.mascara_telefono;
ALTER TABLE ${catalogo}.gold.clientes_contacto SET ROW FILTER ${catalogo}.gobierno.filtro_distrito ON (distrito);
ALTER TABLE ${catalogo}.gold.clientes_contacto ALTER COLUMN email COMMENT 'Correo del cliente; dato personal, visible solo para lectores_pii';
ALTER TABLE ${catalogo}.gold.clientes_contacto ALTER COLUMN telefono COMMENT 'Teléfono del cliente; dato personal, visible solo para lectores_pii';
ALTER TABLE ${catalogo}.gold.clientes_contacto SET TAGS ('dominio' = 'clientes', 'contiene_pii' = 'si');
ALTER TABLE ${catalogo}.gold.clientes_contacto ALTER COLUMN email SET TAGS ('pii' = 'correo');
ALTER TABLE ${catalogo}.gold.clientes_contacto ALTER COLUMN telefono SET TAGS ('pii' = 'telefono');
OPTIMIZE ${catalogo}.gold.clientes_contacto;
