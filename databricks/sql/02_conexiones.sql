CREATE CONNECTION IF NOT EXISTS ${conexion} TYPE sqlserver
OPTIONS (
  host '${servidor}',
  port '1433',
  user secret('${scope}', 'sql-usuario'),
  password secret('${scope}', 'sql-clave')
)
COMMENT 'Azure SQL de pedidos; usuario y contraseña desde el secret scope respaldado por Key Vault';
CREATE FOREIGN CATALOG IF NOT EXISTS ${catalogo_federado} USING CONNECTION ${conexion}
OPTIONS (database '${base}');
COMMENT ON CATALOG ${catalogo_federado} IS 'Consulta federada en vivo a la base de pedidos de Azure SQL; también es la fuente de la ingesta con Lakeflow Connect';
