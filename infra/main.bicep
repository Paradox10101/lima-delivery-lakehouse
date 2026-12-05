targetScope = 'resourceGroup'

@description('Región de todos los recursos; debe tener Databricks serverless')
param ubicacion string = resourceGroup().location

@description('Región del servidor de Azure SQL; puede diferir de la de Databricks si la suscripción tiene restringida la creación de servidores allí')
param ubicacionSql string = ubicacion

@description('Prefijo corto para los nombres de los recursos')
@maxLength(6)
param prefijo string = 'lmdlv'

@description('Usuario administrador del servidor de Azure SQL')
param sqlUsuario string = 'admin_delivery'

@secure()
@description('Contraseña del administrador de Azure SQL; se guarda solo en Key Vault')
param sqlClave string

@description('IP pública desde la que se cargan los datos de prueba en Azure SQL')
param ipCliente string

@description('Rangos IPv4 de salida de Databricks serverless en la región, de https://www.databricks.com/networking/v1/ip-ranges.json')
param rangosDatabricks array

@description('Object ID del usuario que administra los secretos de Key Vault')
param usuarioObjectId string

@description('Object ID del service principal de Azure Databricks (aplicación 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d) en el tenant; lee los secretos del scope respaldado por Key Vault')
param databricksObjectId string

@description('Correo que recibe los avisos del presupuesto y de la alerta')
param correoAvisos string

@description('Tope mensual del presupuesto, en dólares')
param montoPresupuesto int = 80

@description('Primer día del mes en que empieza el presupuesto, en formato yyyy-MM-01')
param inicioPresupuesto string

@description('Despliega el módulo de seguimiento: Cosmos DB, Data Factory y la zona de aterrizaje')
param desplegarSeguimiento bool = true

var sufijo = uniqueString(resourceGroup().id)
var sufijoSql = uniqueString(resourceGroup().id, ubicacionSql)
var camposSeguimiento = [
  { nombre: 'evento_id', tipo: 'String' }
  { nombre: 'pedido_id', tipo: 'String' }
  { nombre: 'estado', tipo: 'String' }
  { nombre: 'distrito', tipo: 'String' }
  { nombre: 'repartidor_id', tipo: 'Int64' }
  { nombre: 'ts_evento', tipo: 'DateTime' }
  { nombre: 'ts_cosmos', tipo: 'Int64' }
]
var rolLectorEscritorBlob = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')

resource databricks 'Microsoft.Databricks/workspaces@2026-01-01' = {
  name: 'dbw-${prefijo}-lakehouse'
  location: ubicacion
  sku: {
    name: 'premium'
  }
  properties: {
    computeMode: 'Serverless'
  }
}

resource almacenamiento 'Microsoft.Storage/storageAccounts@2024-01-01' = {
  name: 'st${prefijo}${sufijo}'
  location: ubicacion
  kind: 'StorageV2'
  sku: {
    name: 'Standard_LRS'
  }
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
  }
}

resource servicioBlob 'Microsoft.Storage/storageAccounts/blobServices@2024-01-01' = {
  parent: almacenamiento
  name: 'default'
}

resource contenedorAterrizaje 'Microsoft.Storage/storageAccounts/blobServices/containers@2024-01-01' = {
  parent: servicioBlob
  name: 'aterrizaje'
}

resource contenedorLago 'Microsoft.Storage/storageAccounts/blobServices/containers@2024-01-01' = {
  parent: servicioBlob
  name: 'lago'
}

resource conectorAcceso 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: 'ac-${prefijo}-lakehouse'
  location: ubicacion
  identity: {
    type: 'SystemAssigned'
  }
}

resource rolConector 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(almacenamiento.id, conectorAcceso.id, rolLectorEscritorBlob)
  scope: almacenamiento
  properties: {
    roleDefinitionId: rolLectorEscritorBlob
    principalId: conectorAcceso.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource servidorSql 'Microsoft.Sql/servers@2023-08-01' = {
  name: 'sql-${prefijo}-${sufijoSql}'
  location: ubicacionSql
  properties: {
    administratorLogin: sqlUsuario
    administratorLoginPassword: sqlClave
    minimalTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
  }
}

resource baseSql 'Microsoft.Sql/servers/databases@2023-08-01' = {
  parent: servidorSql
  name: 'pedidos'
  location: ubicacionSql
  sku: {
    name: 'GP_S_Gen5'
    tier: 'GeneralPurpose'
    family: 'Gen5'
    capacity: 2
  }
  properties: {
    useFreeLimit: true
    freeLimitExhaustionBehavior: 'AutoPause'
    maxSizeBytes: 34359738368
    requestedBackupStorageRedundancy: 'Local'
  }
}

resource reglaCliente 'Microsoft.Sql/servers/firewallRules@2023-08-01' = {
  parent: servidorSql
  name: 'cliente-carga'
  properties: {
    startIpAddress: ipCliente
    endIpAddress: ipCliente
  }
}

resource reglasDatabricks 'Microsoft.Sql/servers/firewallRules@2023-08-01' = [for (rango, i) in rangosDatabricks: {
  parent: servidorSql
  name: 'databricks-serverless-${i}'
  properties: {
    startIpAddress: parseCidr(rango).network
    endIpAddress: parseCidr(rango).broadcast
  }
}]

resource bovedaClaves 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: 'kv-${prefijo}-${sufijo}'
  location: ubicacion
  properties: {
    tenantId: tenant().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    enableRbacAuthorization: false
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
    accessPolicies: [
      {
        tenantId: tenant().tenantId
        objectId: usuarioObjectId
        permissions: {
          secrets: [
            'get'
            'list'
            'set'
            'delete'
            'purge'
          ]
        }
      }
      {
        tenantId: tenant().tenantId
        objectId: databricksObjectId
        permissions: {
          secrets: [
            'get'
            'list'
          ]
        }
      }
    ]
  }
}

resource secretoSql 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: bovedaClaves
  name: 'sql-clave'
  properties: {
    value: sqlClave
  }
}

resource secretoUsuarioSql 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: bovedaClaves
  name: 'sql-usuario'
  properties: {
    value: sqlUsuario
  }
}

resource registros 'Microsoft.OperationalInsights/workspaces@2022-10-01' = {
  name: 'log-${prefijo}-${sufijo}'
  location: ubicacion
  properties: {
    sku: {
      name: 'PerGB2018'
    }
    retentionInDays: 30
  }
}

resource grupoAcciones 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: 'ag-${prefijo}-avisos'
  location: 'global'
  properties: {
    groupShortName: 'avisos'
    enabled: true
    emailReceivers: [
      {
        name: 'correo'
        emailAddress: correoAvisos
        useCommonAlertSchema: true
      }
    ]
  }
}

resource presupuesto 'Microsoft.Consumption/budgets@2024-08-01' = {
  name: 'presupuesto-${prefijo}'
  properties: {
    category: 'Cost'
    amount: montoPresupuesto
    timeGrain: 'Monthly'
    timePeriod: {
      startDate: inicioPresupuesto
    }
    notifications: {
      real50: {
        enabled: true
        operator: 'GreaterThan'
        threshold: 50
        thresholdType: 'Actual'
        contactEmails: [
          correoAvisos
        ]
        locale: 'es-es'
      }
      real90: {
        enabled: true
        operator: 'GreaterThan'
        threshold: 90
        thresholdType: 'Actual'
        contactEmails: [
          correoAvisos
        ]
        locale: 'es-es'
      }
    }
  }
}

resource cosmos 'Microsoft.DocumentDB/databaseAccounts@2024-11-15' = if (desplegarSeguimiento) {
  name: 'cosmos-${prefijo}-${sufijo}'
  location: ubicacion
  kind: 'GlobalDocumentDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    enableFreeTier: true
    consistencyPolicy: {
      defaultConsistencyLevel: 'Session'
    }
    locations: [
      {
        locationName: ubicacion
        failoverPriority: 0
        isZoneRedundant: false
      }
    ]
  }
}

resource baseCosmos 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-11-15' = if (desplegarSeguimiento) {
  parent: cosmos
  name: 'delivery'
  properties: {
    resource: {
      id: 'delivery'
    }
    options: {
      throughput: 400
    }
  }
}

resource contenedorSeguimiento 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-11-15' = if (desplegarSeguimiento) {
  parent: baseCosmos
  name: 'seguimiento'
  properties: {
    resource: {
      id: 'seguimiento'
      partitionKey: {
        paths: [
          '/pedido_id'
        ]
        kind: 'Hash'
      }
    }
  }
}

resource fabrica 'Microsoft.DataFactory/factories@2018-06-01' = if (desplegarSeguimiento) {
  name: 'adf-${prefijo}-${sufijo}'
  location: ubicacion
  identity: {
    type: 'SystemAssigned'
  }
}

resource rolFabrica 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (desplegarSeguimiento) {
  name: guid(almacenamiento.id, 'adf', rolLectorEscritorBlob)
  scope: almacenamiento
  properties: {
    roleDefinitionId: rolLectorEscritorBlob
    principalId: fabrica!.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource enlaceCosmos 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = if (desplegarSeguimiento) {
  parent: fabrica
  name: 'ls_cosmos_seguimiento'
  properties: {
    type: 'CosmosDb'
    typeProperties: {
      connectionString: 'AccountEndpoint=${cosmos!.properties.documentEndpoint};Database=delivery'
      accountKey: {
        type: 'SecureString'
        value: cosmos!.listKeys().primaryMasterKey
      }
    }
  }
}

resource enlaceLago 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = if (desplegarSeguimiento) {
  parent: fabrica
  name: 'ls_lago'
  properties: {
    type: 'AzureBlobFS'
    typeProperties: {
      url: almacenamiento.properties.primaryEndpoints.dfs
    }
  }
}

resource conjuntoCosmos 'Microsoft.DataFactory/factories/datasets@2018-06-01' = if (desplegarSeguimiento) {
  parent: fabrica
  name: 'ds_cosmos_seguimiento'
  properties: {
    type: 'CosmosDbSqlApiCollection'
    linkedServiceName: {
      referenceName: enlaceCosmos.name
      type: 'LinkedServiceReference'
    }
    typeProperties: {
      collectionName: 'seguimiento'
    }
  }
}

resource conjuntoParquet 'Microsoft.DataFactory/factories/datasets@2018-06-01' = if (desplegarSeguimiento) {
  parent: fabrica
  name: 'ds_parquet_aterrizaje'
  properties: {
    type: 'Parquet'
    linkedServiceName: {
      referenceName: enlaceLago.name
      type: 'LinkedServiceReference'
    }
    parameters: {
      carpeta: {
        type: 'String'
      }
    }
    typeProperties: {
      location: {
        type: 'AzureBlobFSLocation'
        fileSystem: contenedorAterrizaje.name
        folderPath: {
          value: '@dataset().carpeta'
          type: 'Expression'
        }
      }
      compressionCodec: 'snappy'
    }
  }
}

resource tuberia 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = if (desplegarSeguimiento) {
  parent: fabrica
  name: 'pl_seguimiento_incremental'
  properties: {
    parameters: {
      desde: {
        type: 'int'
        defaultValue: 0
      }
    }
    activities: [
      {
        name: 'CopiarSeguimiento'
        type: 'Copy'
        inputs: [
          {
            referenceName: conjuntoCosmos.name
            type: 'DatasetReference'
          }
        ]
        outputs: [
          {
            referenceName: conjuntoParquet.name
            type: 'DatasetReference'
            parameters: {
              carpeta: {
                value: '@concat(\'seguimiento/carga=\', formatDateTime(utcnow(), \'yyyyMMddHHmmss\'))'
                type: 'Expression'
              }
            }
          }
        ]
        typeProperties: {
          source: {
            type: 'CosmosDbSqlApiSource'
            query: {
              value: '@concat(\'SELECT c.evento_id, c.pedido_id, c.estado, c.distrito, c.repartidor_id, c.ts_evento, c._ts AS ts_cosmos FROM c WHERE c._ts > \', string(pipeline().parameters.desde))'
              type: 'Expression'
            }
          }
          sink: {
            type: 'ParquetSink'
            storeSettings: {
              type: 'AzureBlobFSWriteSettings'
            }
            formatSettings: {
              type: 'ParquetWriteSettings'
            }
          }
          translator: {
            type: 'TabularTranslator'
            mappings: [for campo in camposSeguimiento: {
              source: {
                path: '$[\'${campo.nombre}\']'
                type: campo.tipo
              }
              sink: {
                name: campo.nombre
                type: campo.tipo
              }
            }]
          }
        }
      }
    ]
  }
}

output workspaceUrl string = databricks.properties.workspaceUrl
output workspaceId string = databricks.id
output servidorSql string = servidorSql.properties.fullyQualifiedDomainName
output baseSql string = baseSql.name
output bovedaUri string = bovedaClaves.properties.vaultUri
output bovedaId string = bovedaClaves.id
output conectorAccesoId string = conectorAcceso.id
output cuentaAlmacenamiento string = almacenamiento.name
output rutaAterrizaje string = 'abfss://${contenedorAterrizaje.name}@${almacenamiento.name}.dfs.${environment().suffixes.storage}/'
output rutaLago string = 'abfss://${contenedorLago.name}@${almacenamiento.name}.dfs.${environment().suffixes.storage}/'
output registrosId string = registros.id
output grupoAccionesId string = grupoAcciones.id
output baseSqlId string = baseSql.id
output cosmosCuenta string = desplegarSeguimiento ? cosmos!.name : ''
output fabrica string = desplegarSeguimiento ? fabrica!.name : ''
