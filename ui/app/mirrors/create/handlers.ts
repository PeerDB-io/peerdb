import { notifyErr } from '@/app/utils/notify';
import QRepQueryTemplate from '@/app/utils/qreptemplate';
import { DBTypeToGoodText } from '@/components/PeerTypeComponent';
import {
  BigqueryCdcEventsFunction,
  bigqueryCdcEventsFunctionFromJSON,
  BigQueryReplicationMethod,
  bigQueryReplicationMethodFromJSON,
  FlowConnectionConfigs,
  QRepConfig,
  QRepWriteType,
  TableEngine,
  TableMapping,
  TypeSystem,
} from '@/grpc_generated/flow';
import { DBType, dBTypeToJSON } from '@/grpc_generated/peers';
import {
  AllTablesResponse,
  ColumnsTypeConversionResponse,
  CreateCDCFlowRequest,
  CreateQRepFlowRequest,
  PeerPublicationsResponse,
  PeerSchemasResponse,
  SchemaTablesResponse,
  TableColumnsResponse,
} from '@/grpc_generated/route';
import { CDCConfig, TableMapRow } from '../../dto/MirrorsDTO';

import {
  cdcSchema,
  flowNameSchema,
  qrepSchema,
  tableMappingSchema,
} from './schema';

export function IsQueuePeer(peerType?: DBType): boolean {
  return (
    !!peerType &&
    (peerType === DBType.KAFKA ||
      peerType === DBType.PUBSUB ||
      peerType === DBType.EVENTHUBS)
  );
}

export function IsEventhubsPeer(peerType?: DBType): boolean {
  return (
    (!!peerType && peerType === DBType.EVENTHUBS) ||
    peerType?.toString() === DBType[DBType.EVENTHUBS]
  );
}

export function IsPostgresPeer(peerType?: DBType): boolean {
  return (
    (!!peerType && peerType === DBType.POSTGRES) ||
    peerType?.toString() === DBType[DBType.POSTGRES]
  );
}

export function IsClickHousePeer(peerType?: DBType): boolean {
  return (
    (!!peerType && peerType === DBType.CLICKHOUSE) ||
    peerType?.toString() === DBType[DBType.CLICKHOUSE]
  );
}

export function IsBigQueryPeer(peerType?: DBType): boolean {
  // BIGQUERY is enum value 0, so a truthiness guard would exclude it
  return (
    peerType === DBType.BIGQUERY ||
    peerType?.toString() === DBType[DBType.BIGQUERY]
  );
}

function ValidSchemaQualifiedTarget(
  peerType: DBType,
  tableName: string
): boolean {
  const schemaRequiredPeer =
    peerType === DBType.POSTGRES || peerType === DBType.SNOWFLAKE;
  if (!schemaRequiredPeer) {
    return true;
  }

  return !!tableName && tableName.includes('.') && !tableName.startsWith('.');
}

// Pre-flight checks for a BigQuery CDC mirror (config.bigqueryCdcConfig is set), returning an
// error message or ''. The backend re-validates all of this, but catching it here avoids a round trip.
// Backend rules: destination must be ClickHouse (flow/cmd/validate_mirror.go); QUERY needs a
// watermark column and EVENTS an events function on every table (flow/pkg/bigquery/validation.go);
// a snapshot needs a gs:// staging path (parseGCSPath in flow/connectors/bigquery/gcp.go).
function validateBigQueryCDC(
  tableMappings: TableMapping[],
  config: CDCConfig,
  destinationType: DBType
): string {
  if (!config.bigqueryCdcConfig) {
    return '';
  }

  if (!IsClickHousePeer(destinationType)) {
    return 'BigQuery CDC requires a ClickHouse destination';
  }

  // Enums may be numbers or strings depending on where the config came from
  const method = bigQueryReplicationMethodFromJSON(
    config.bigqueryCdcConfig.replicationMethod
  );
  if (method === BigQueryReplicationMethod.BIGQUERY_REPLICATION_METHOD_QUERY) {
    const missing = tableMappings.find((t) => !t.queryCdcWatermarkColumn);
    if (missing) {
      return `Select a watermark column for table ${missing.sourceTableIdentifier}`;
    }
  } else if (
    method === BigQueryReplicationMethod.BIGQUERY_REPLICATION_METHOD_EVENTS
  ) {
    const missing = tableMappings.find((t) => {
      const fn = bigqueryCdcEventsFunctionFromJSON(t.bigqueryCdcEventsFunction);
      return (
        fn !== BigqueryCdcEventsFunction.BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS &&
        fn !== BigqueryCdcEventsFunction.BIGQUERY_CDC_EVENTS_FUNCTION_CHANGES
      );
    });
    if (missing) {
      return `Select an events function (APPENDS or CHANGES) for table ${missing.sourceTableIdentifier}`;
    }
  } else {
    return 'Select a BigQuery replication method';
  }

  if (
    config.doInitialSnapshot &&
    !config.snapshotStagingPath.startsWith('gs://')
  ) {
    return 'Snapshot Staging Path must be a GCS location like gs://bucket/prefix';
  }

  return '';
}

function CDCCheck(
  flowJobName: string,
  rows: TableMapRow[],
  config: CDCConfig,
  destinationType: DBType
) {
  const flowNameValid = flowNameSchema.safeParse(flowJobName);
  if (!flowNameValid.success) {
    return flowNameValid.error.issues[0].message;
  }

  if (config.envString) {
    try {
      JSON.parse(config.envString);
    } catch (err: any) {
      return err.message;
    }
  }

  const tableNameMapping = reformattedTableMapping(rows);
  const fieldErr = validateCDCFields(tableNameMapping, config, destinationType);
  if (fieldErr) {
    return fieldErr;
  }

  config.tableMappings = tableNameMapping as TableMapping[];
  config.flowJobName = flowJobName;

  if (IsEventhubsPeer(destinationType)) {
    config.doInitialSnapshot = false;
  }

  if (config.doInitialSnapshot == false && config.initialSnapshotOnly == true) {
    return 'Initial Snapshot Only cannot be true if Initial Snapshot is false.';
  }

  if (config.doInitialSnapshot == true && config.replicationSlotName !== '') {
    config.replicationSlotName = '';
  }

  // Snapshot-only mirrors never take the query CDC path. Validate against a
  // copy so toggling Initial Copy Only back off keeps the user's BigQuery config.
  const bigqueryErr = validateBigQueryCDC(
    config.tableMappings,
    config.initialSnapshotOnly
      ? { ...config, bigqueryCdcConfig: undefined }
      : config,
    destinationType
  );
  if (bigqueryErr) {
    return bigqueryErr;
  }

  if (!IsPostgresPeer(destinationType)) {
    config.system = TypeSystem.Q;
  }

  if (IsQueuePeer(destinationType)) {
    config.softDeleteColName = '';
  }

  return '';
}

// check if table names are schema-qualified if applicable
function validateSchemaQualification(
  tableMapping: (TableMapping | undefined)[],
  destinationType: DBType
): string {
  for (const table of tableMapping) {
    if (
      !ValidSchemaQualifiedTarget(
        destinationType,
        table!.destinationTableIdentifier
      )
    ) {
      return `Destination table ${
        table?.destinationTableIdentifier
      } should be schema qualified`;
    }
  }
  return '';
}

function validateCDCFields(
  tableMapping: (TableMapping | undefined)[],
  config: CDCConfig,
  destinationType: DBType
): string | undefined {
  const tableQualificationErr = validateSchemaQualification(
    tableMapping,
    destinationType
  );
  if (tableQualificationErr) {
    return tableQualificationErr;
  }
  const tablesValidity = tableMappingSchema.safeParse(tableMapping);
  if (!tablesValidity.success) {
    return tablesValidity.error.issues[0].message;
  }

  const configValidity = cdcSchema.safeParse(config);
  if (!configValidity.success) {
    return configValidity.error.issues[0].message;
  }
}

function validateQRepFields(
  query: string,
  config: QRepConfig
): string | undefined {
  if (query.length < 5) {
    return 'Query is invalid';
  }
  const configValidity = qrepSchema.safeParse(config);
  if (!configValidity.success) {
    return configValidity.error.issues[0].message;
  }
}

function reformattedTableMapping(tableMapping: TableMapRow[]): TableMapping[] {
  return tableMapping
    .filter((row) => row?.selected === true && row?.canMirror === true)
    .map((row) => ({
      sourceTableIdentifier: row.source,
      destinationTableIdentifier: row.destination,
      partitionKey: row.partitionKey,
      exclude: Array.from(row.exclude),
      columns: row.columns,
      engine: row.engine,
      shardingKey: row.shardingKey,
      policyName: row.policyName,
      partitionByExpr: row.partitionByExpr,
      bigqueryCdcEventsFunction: row.bigqueryCdcEventsFunction,
      queryCdcWatermarkColumn: row.queryCdcWatermarkColumn,
      structuredIngestionConfig: row.structuredIngestionConfig,
      mongoConfig: row.mongoConfig,
    }));
}

export function changesToTablesMapping(
  tableMapping: TableMapRow[],
  currentTableMapping: Map<string, TableMapping[]>,
  isRemoval: boolean
): TableMapping[] {
  const mapping = tableMapping
    .filter((row) => {
      const isSelected = row?.selected === true && row?.canMirror === true;
      const isCurrentMapping = currentTableMapping
        .get(row.schema)
        ?.map((tableMap) => tableMap.sourceTableIdentifier)
        .includes(row.source);
      // if not in current mapping, and selected, it's an addition
      if (!isCurrentMapping && isSelected && !isRemoval) {
        return true;
      }
      // if in current mapping, and not selected, it's a removal
      if (isCurrentMapping && !isSelected && isRemoval) {
        return true;
      }
      return false;
    })
    .map(
      (row) =>
        ({
          sourceTableIdentifier: row.source,
          destinationTableIdentifier: row.destination,
          partitionKey: row.partitionKey,
          exclude: Array.from(row.exclude),
          columns: row.columns,
          engine: row.engine,
          shardingKey: row.shardingKey,
          policyName: row.policyName,
          partitionByExpr: row.partitionByExpr,
          bigqueryCdcEventsFunction: row.bigqueryCdcEventsFunction,
          queryCdcWatermarkColumn: row.queryCdcWatermarkColumn,
          structuredIngestionConfig: row.structuredIngestionConfig,
          mongoConfig: row.mongoConfig,
        }) as TableMapping
    );
  return mapping;
}

function processCDCConfig(a: CDCConfig): FlowConnectionConfigs {
  if (a.initialSnapshotOnly && a.bigqueryCdcConfig) {
    // Keep snapshot-only mirrors off the query CDC path without mutating state
    a = { ...a, bigqueryCdcConfig: undefined };
  }
  if (a.disablePeerDBColumns) {
    a.softDeleteColName = '';
    a.syncedAtColName = '';
  }
  if (a.envString) {
    a.env = JSON.parse(a.envString);
  }
  if (a.postgresCdcConfig?.replicateDdl) {
    // replicated DDL recreates source types on the destination, and needs the destination to
    // start as a copy of the source schema
    a.system = TypeSystem.PG;
    a.env = { PEERDB_PG_AUTOMATED_SCHEMA_DUMP: 'true', ...a.env };
  }
  return a as FlowConnectionConfigs;
}

export async function handleCreateCDC(
  flowJobName: string,
  rows: TableMapRow[],
  config: CDCConfig,
  destinationType: DBType,
  route: RouteCallback
) {
  const err = CDCCheck(flowJobName, rows, config, destinationType);
  if (err) {
    notifyErr(err);
    return;
  }

  const res = await fetch('/api/v1/flows/cdc/create', {
    method: 'POST',
    body: JSON.stringify({
      connectionConfigs: processCDCConfig(config),
    } as CreateCDCFlowRequest),
  });
  if (!res.ok) {
    notifyErr((await res.json()).message || 'Unable to create mirror.');
    return;
  }
  notifyErr('CDC Mirror created successfully', true);
  route();
}

function quotedWatermarkTable(watermarkTable: string): string {
  if (watermarkTable.includes('.')) {
    const [schema, table] = watermarkTable.split('.');
    return `"${schema}"."${table}"`;
  } else {
    return `"${watermarkTable}"`;
  }
}

export async function handleCreateQRep(
  flowJobName: string,
  query: string,
  config: QRepConfig,
  destinationType: DBType,
  route: RouteCallback,
  xmin?: boolean
) {
  const flowNameValid = flowNameSchema.safeParse(flowJobName);
  if (!flowNameValid.success) {
    const flowNameErr = flowNameValid.error.issues[0].message;
    notifyErr(flowNameErr);
    return;
  }

  if (query === QRepQueryTemplate && !xmin) {
    notifyErr('Please fill in the query box');
    return;
  }

  if (
    !xmin &&
    config.writeMode?.writeType != QRepWriteType.QREP_WRITE_MODE_OVERWRITE &&
    !(query.includes('{{.start}}') && query.includes('{{.end}}'))
  ) {
    notifyErr(
      'Please include placeholders {{.start}} and {{.end}} in the query'
    );
    return;
  }

  if (xmin == true) {
    config.watermarkColumn = 'xmin';
    config.query = `SELECT * FROM ${quotedWatermarkTable(config.watermarkTable)}`;
    query = config.query;
    config.initialCopyOnly = false;
  }

  if (
    config.writeMode?.writeType == QRepWriteType.QREP_WRITE_MODE_UPSERT &&
    (!config.writeMode?.upsertKeyColumns ||
      config.writeMode?.upsertKeyColumns.length == 0)
  ) {
    notifyErr('For upsert mode, unique key columns cannot be empty.');
    return;
  }
  const fieldErr = validateQRepFields(query, config);
  if (fieldErr) {
    notifyErr(fieldErr);
    return;
  }
  config.flowJobName = flowJobName;
  config.query = query;

  if (
    !ValidSchemaQualifiedTarget(
      destinationType,
      config.destinationTableIdentifier
    )
  ) {
    notifyErr(
      `Destination table should be schema qualified for ${DBTypeToGoodText(
        destinationType
      )} targets`
    );
    return;
  }

  const res = await fetch('/api/v1/flows/qrep/create', {
    method: 'POST',
    body: JSON.stringify({
      qrepConfig: config,
    } as CreateQRepFlowRequest),
  });
  if (!res.ok) {
    notifyErr((await res.json()).message || 'Unable to create mirror.');
    return;
  }
  notifyErr('Query Replication Mirror created successfully');
  route();
}

export async function fetchSchemas(peer_name: string) {
  const schemasRes: PeerSchemasResponse = await fetch(
    `/api/v1/peers/schemas?peer_name=${encodeURIComponent(peer_name)}`,
    {
      cache: 'no-store',
    }
  ).then((res) => res.json());
  return schemasRes.schemas;
}

export function getDefaultDestinationTable(
  peerType: DBType,
  schemaName: string,
  tableName: string
) {
  if (
    peerType.toString() == 'BIGQUERY' ||
    dBTypeToJSON(peerType) == 'BIGQUERY'
  ) {
    if (schemaName.length === 0) {
      return tableName;
    }
    return `${schemaName}_${tableName}`;
  }

  if (
    peerType.toString() == 'CLICKHOUSE' ||
    dBTypeToJSON(peerType) == 'CLICKHOUSE'
  ) {
    if (schemaName.length === 0) {
      return tableName;
    }
    return `${schemaName}_${tableName}`;
  }

  if (
    peerType.toString() == 'EVENTHUBS' ||
    dBTypeToJSON(peerType) == 'EVENTHUBS'
  ) {
    return `<namespace>.${schemaName}_${tableName}.<partition_column>`;
  }

  if (schemaName.length === 0) {
    return tableName;
  }

  return `${schemaName}.${tableName}`;
}

export async function fetchTables(
  peerName: string,
  schemaName: string,
  targetSchemaName: string,
  peerType?: DBType,
  initialLoadOnly?: boolean
): Promise<{ tables: TableMapRow[]; structuredIngestionSupported: boolean }> {
  if (schemaName.length === 0) {
    return { tables: [], structuredIngestionSupported: false };
  }
  const tablesRes: SchemaTablesResponse = await fetch(
    `/api/v1/peers/tables?peerName=${encodeURIComponent(
      peerName
    )}&schema_name=${encodeURIComponent(schemaName)}&cdc_enabled=${!initialLoadOnly}`,
    {
      cache: 'no-store',
    }
  ).then((res) => res.json());

  let tables: TableMapRow[] = [];
  const tableRes = tablesRes.tables;
  if (tableRes) {
    for (const tableObject of tableRes) {
      const dstName = getDefaultDestinationTable(
        peerType!,
        targetSchemaName,
        tableObject.tableName
      );
      tables.push({
        schema: schemaName,
        source: `${schemaName}.${tableObject.tableName}`,
        destination: dstName,
        partitionKey: '',
        exclude: new Set(),
        selected: false,
        canMirror: tableObject.canMirror,
        tableSize: tableObject.tableSize,
        editingDisabled: false,
        columns: [],
        engine: TableEngine.CH_ENGINE_REPLACING_MERGE_TREE,
        shardingKey: '',
        policyName: '',
        partitionByExpr: '',
        bigqueryCdcEventsFunction:
          BigqueryCdcEventsFunction.BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
        queryCdcWatermarkColumn: '',
        isReplicaIdentityFull: tableObject.isReplicaIdentityFull,
        isUnlogged: tableObject.isUnlogged,
        hasPrimaryKeyOrReplicaIdentity:
          tableObject.hasPrimaryKeyOrReplicaIdentity,
        structuredIngestionConfig: undefined,
        mongoConfig: undefined,
      });
    }
  }
  return {
    tables,
    structuredIngestionSupported: tablesRes.structuredIngestionSupported,
  };
}

export async function fetchColumns(
  peerName: string,
  schemaName: string,
  tableName: string
) {
  if (peerName?.length === 0) return [];
  const columnsRes: TableColumnsResponse = await fetch(
    `/api/v1/peers/columns?peer_name=${encodeURIComponent(
      peerName
    )}&schema_name=${encodeURIComponent(schemaName)}&table_name=${encodeURIComponent(tableName)}`,
    {
      cache: 'no-store',
    }
  ).then((res) => res.json());
  return columnsRes.columns;
}

export async function fetchAllTables(peerName: string) {
  if (peerName?.length === 0) return [];
  const tablesRes: AllTablesResponse = await fetch(
    `/api/v1/peers/tables/all?peer_name=${encodeURIComponent(peerName)}`,
    {
      cache: 'no-store',
    }
  ).then((res) => res.json());
  return tablesRes.tables;
}

export async function fetchAllTypeConversions(peerType: DBType) {
  const typeConversionsRes: ColumnsTypeConversionResponse = await fetch(
    `/api/v1/peers/columns/all_type_conversions?destination_peer_type=${encodeURIComponent(peerType)}`,
    {
      cache: 'no-store',
    }
  ).then((res) => res.json());
  return typeConversionsRes.conversions;
}

export async function handleValidateCDC(
  flowJobName: string,
  rows: TableMapRow[],
  config: CDCConfig,
  destinationType: DBType
) {
  const err = CDCCheck(flowJobName, rows, config, destinationType);
  if (err) {
    notifyErr(err);
    return;
  }
  const statusRes = await fetch('/api/v1/mirrors/cdc/validate', {
    method: 'POST',
    body: JSON.stringify({
      connectionConfigs: processCDCConfig(config),
    }),
  });
  if (statusRes.ok) {
    notifyErr('CDC Mirror is valid', true);
  } else {
    const errRes = await statusRes.json();
    notifyErr('CDC Mirror is invalid: ' + errRes.message);
  }
}

export async function fetchPublications(peerName: string) {
  const publicationsRes: PeerPublicationsResponse = await fetch(
    `/api/v1/peers/publications?peer_name=${encodeURIComponent(peerName)}`,
    {
      cache: 'no-store',
    }
  ).then((res) => res.json());
  return publicationsRes.publicationNames;
}
