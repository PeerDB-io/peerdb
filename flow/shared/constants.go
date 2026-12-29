package shared

import (
	"time"

	"go.temporal.io/sdk/temporal"
)

var Year0000 = time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)

// PeerDB Internal Version System
//
// This versioning system allows PeerDB to introduce breaking changes to data formats,
// connector behavior, and destination-specific settings in a backward-compatible way.
//
// ## How it works:
//   - Each mirror is created with an internal version number stored in the
//     FlowConnectionConfigsCore.Version field in the catalog database
//   - The version is set once when a mirror is created and persists for the lifetime of that mirror
//   - New mirrors are created with InternalVersion_Latest
//   - Existing mirrors continue using their original version, ensuring stable behavior across upgrades
//
// ## How to add a new version:
//  1. Add a new constant below with a descriptive name and a comment explaining the change
//  2. Add version checks in the relevant connector code (e.g., if version >= InternalVersion_MyFeature)
//  3. Add e2e test to verify both old and new versions work correctly (old mirrors keep old behavior, new mirrors get new behavior)

const (
	InternalVersion_First uint32 = iota
	// Postgres: vector types ("vector", "halfvec", "sparsevec") replicated as float arrays instead of string
	InternalVersion_PgVectorAsFloatArray
	// MongoDB: rename `_full_document` column to `doc`
	InternalVersion_MongoDBFullDocumentColumnToDoc
	// All: setting json_type_escape_dots_in_keys = true when inserting JSON column to ClickHouse (only impacts MongoDB today)
	InternalVersion_JsonEscapeDotsInKeys
	// MongoDB: `_id` column values stored as-is without redundant quotes
	InternalVersion_MongoDBIdWithoutRedundantQuotes
	// MySQL: convert enums to integers for older versions without binlog row metadata support
	InternalVersion_MySQL5ConvertEnumsToInts
	// MySQL: convert BIT to UInt64
	InternalVersion_MySQLConvertBitToUInt64
	// MySQL: convert sets to integers for older versions without binlog row metadata support
	InternalVersion_MySQL5ConvertSetsToInts
	// All: infer date-like and timestamp-like string fields in JSON columns as DateTime64 when
	// inserting into ClickHouse. Otherwise inference is indeterministic depending on initial
	// input data, and can silently corrupts out-of-range values (e,g, pre-1970 date becomes 1970-01-01).
	InternalVersion_AlwaysUseDateTime64Inference
	// Postgres/MySQL: wrap non-object JSON values (scalars, arrays, JSON null) as {"_value": ...} when
	// PEERDB_CLICKHOUSE_ENABLE_JSON is on, since ClickHouse JSON only accepts objects at the top level
	InternalVersion_WrapNonObjectJSON
	// Postgres: the elements of json[]/jsonb[] values going into a ClickHouse Array(JSON) or Array(Nullable(JSON))
	// column (an explicit destination type) are wrapped like json values, as the JSON type only takes objects
	InternalVersion_WrapJSONArrayElements
	// MariaDB: type a LONGTEXT column that carries a json_valid check as JSON, which is how MariaDB
	// stores a column declared JSON; older mirrors keep typing it as a string
	InternalVersion_MariaDBJSONColumns
	// Postgres: json[]/jsonb[] land in Array(JSON) instead of String with PEERDB_CLICKHOUSE_ENABLE_JSON
	InternalVersion_JSONArrayAsArrayJSON
	// Postgres to Postgres (PG type system): TRUNCATE on the source truncates the destination tables;
	// older mirrors ignore it, as before
	InternalVersion_PostgresTruncate
	// MySQL: snapshot reads FLOAT columns with all their digits, matching CDC;
	// older mirrors keep the values the server rounds in its text protocol
	InternalVersion_MySQLSnapshotExactFloat

	TotalNumberOfInternalVersions
	InternalVersion_Latest = TotalNumberOfInternalVersions - 1
)

type (
	ContextKey  string
	TaskQueueID string
)

func (c ContextKey) String() string {
	return string(c)
}

const (
	// Task Queues
	PeerFlowTaskQueue        TaskQueueID = "peer-flow-task-queue"
	SnapshotFlowTaskQueue    TaskQueueID = "snapshot-flow-task-queue"
	MaintenanceFlowTaskQueue TaskQueueID = "maintenance-flow-task-queue"

	// Queries
	CDCFlowStateQuery  = "q-cdc-flow-state"
	CDCFlowConfigQuery = "q-cdc-flow-config"
	QRepFlowStateQuery = "q-qrep-flow-state"
)

var MirrorNameSearchAttribute = temporal.NewSearchAttributeKeyString("MirrorName")

func NewSearchAttributes(mirrorName string) temporal.SearchAttributes {
	return temporal.NewSearchAttributes(MirrorNameSearchAttribute.ValueSet(mirrorName))
}

const (
	FlowNameKey      ContextKey = "flowName"
	PartitionIDKey   ContextKey = "partitionId"
	DeploymentUIDKey ContextKey = "deploymentUid"
	RequestIdKey     ContextKey = "x-peerdb-request-id"
)

const (
	QRepFetchSize   = 128 * 1024
	QRepChannelSize = 1024
)

const CDCResyncTableSuffix = "_resync"

// SnowflakeClearValueThresholdBytes leaves headroom below Snowflake's 16 MiB value limit.
const SnowflakeClearValueThresholdBytes = 15 * 1024 * 1024

func Val[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

// Flag constants for flow config Flags mapping
const (
	Flag_ClickHouseTime64Enabled = "clickhouse_time64_enabled"
	// the destination is a ClickHouse that has the native JSON type (>= 25.3), so JSON columns can land in it,
	// through PEERDB_CLICKHOUSE_ENABLE_JSON or an explicit JSON destination type; decided once at mirror creation
	Flag_ClickHouseJSONSupported = "clickhouse_json_supported"
)
