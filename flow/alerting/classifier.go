package alerting

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/bigquery"
	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/api/googleapi"

	"github.com/PeerDB-io/peerdb/flow/internal"
	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

type ErrorAction string

const (
	NotifyUser      ErrorAction = "notify_user"
	Ignore          ErrorAction = "ignore"
	NotifyTelemetry ErrorAction = "notify_telemetry"
)

const (
	MongoShutdownInProgress              = "(ShutdownInProgress)"
	MongoInterruptedDueToReplStateChange = "(InterruptedDueToReplStateChange) operation was interrupted"
	MongoIncompleteReadOfMessageHeader   = "incomplete read of message header"
	MongoUnableToWriteWireMessage        = "unable to write wire message to network"
	MongoTLSInvalidServerCertSignature   = "tls: invalid signature by the server certificate"
	MongoInvalidResumeToken              = "Invalid resume token"
	MongoTooManyCursorsOpened            = "Cannot open a new cursor since too many cursors are already opened"
	MongoSocketIOError                   = "Socket IO error"
	MongoConnectionClosed                = "Connection closed"
	MongoWaitingForSnapshot              = "Error waiting for snapshot not less than"

	// mysqlGeometryLinearRingNotClosedError is the specific WKB parse failure raised by the
	// go-geos library when a LinearRing's points do not close. Used to give a more specific code
	// once we already know the error came from MySQL geometry parsing.
	mysqlGeometryLinearRingNotClosedError = "Points of LinearRing do not form a closed linestring"

	// mysqlServerTLSNotSupported is raised by go-mysql when the server greeting lacks CLIENT_SSL while the client requires TLS
	mysqlServerTLSNotSupported = "the MySQL Server does not support TLS required by the client"

	// http2ClientConnectionLost is raised by golang.org/x/net/http2 in ClientConn.closeForLostPing,
	// which tears down the connection and aborts every in-flight request when a keepalive ping goes
	// unanswered: https://github.com/golang/net/blob/master/http2/transport.go
	// The error is created with errors.New, so there is no sentinel or type to match on.
	http2ClientConnectionLost = "http2: client connection lost"

	// gcpUberMintError is a transient 400 invalid_grant from GCP STS during downscoped token exchange,
	// raised after the source credentials were already accepted.
	gcpUberMintError = "Error getting an UberMint"

	bigQueryChangeHistoryBeforeTimeTravel = "change history start time is before allowed time travel interval"
)

var (
	ClickHouseDecimalParsingRe = regexp.MustCompile(
		`Cannot parse type Decimal\(\d+, \d+\), expected non-empty binary data with size equal to or less than \d+, got \d+`,
	)
	ClickHouseDecimalInsertRe = regexp.MustCompile(
		`Cannot insert Avro decimal with scale \d+ and precision \d+ to ClickHouse type Decimal\(\d+, \d+\) with scale \d+ and precision \d+`,
	)
	// ID(a14c2a1c-edcd-5fcb-73be-bd04e09fccb7) not found in user directories
	ClickHouseNotFoundInUserDirsRe   = regexp.MustCompile("ID\\([a-z0-9-]+\\) not found in `?user directories`?")
	ClickHouseTooManyPartsTableRe    = regexp.MustCompile(`in table '(.+)'\.`)
	ClickHouseObjectStorageIOErrorRe = regexp.MustCompile(
		`unspecified iostream_category error: while reading .+: While executing ReadFromObjectStorage`,
	)
	ClickHouseLockingAttemptForAlterRe = regexp.MustCompile(`Locking attempt for ALTER on .+ has timed out`)
	PostgresPublicationDoesNotExistRe  = regexp.MustCompile(`publication ".*?" does not exist`)
	PostgresSnapshotDoesNotExistRe     = regexp.MustCompile(`snapshot ".*?" does not exist`)
	PostgresWalSegmentRemovedRe        = regexp.MustCompile(`requested WAL segment \w+ has already been removed`)
	PostgresSpillFileMissingRe         = regexp.MustCompile(`Unable to restore changes for xid \d+`)
	// e.g. could not rename file "pg_logical/snapshots/25-3370F40.snap.19943.tmp" to "pg_logical/snapshots/25-3370F40.snap"
	PostgresCouldNotRenameSnapshotRe = regexp.MustCompile(`could not rename file ".*\.snap\..*\.tmp" to ".*\.snap"`)
	// e.g. could not open file "pg_logical/snapshots/2-8B023150.snap.8007.tmp": No such file or directory
	PostgresCouldNotOpenSnapshotRe = regexp.MustCompile(`could not open file ".*\.snap\..*\.tmp"`)
	PostgresNeonDonorWalLaggingRe  = regexp.MustCompile(`requested WAL up to [0-9A-F]+/[0-9A-F]+, but current donor \S+ has only up to`)
	// pg_dump automated schema migration failing because the destination lacks an extension the source uses,
	// e.g. `extension "vector" is not available` or `could not open extension control file ".../vector.control"`.
	PostgresExtensionNotAvailableRe = regexp.MustCompile(
		`extension ".*?" is not available|could not open extension control file`,
	)
	// pg_dump automated schema migration failing because the destination already has an object from the source schema,
	// e.g. `ERROR:  schema "public_v2" already exists` or `ERROR:  relation "users" already exists`.
	PostgresSchemaMigrationObjectExistsRe = regexp.MustCompile(`ERROR:\s+[^\n]* already exists`)

	MySqlRdsBinlogFileNotFoundRe = regexp.MustCompile(`File '/rdsdbdata/log/binlog/mysql-bin-changelog.\d+' not found`)
	MongoPoolClearedErrorRe      = regexp.MustCompile(`connection pool for .+ was cleared because another operation failed with`)

	// BigQuery error reasons documented as safe to retry
	bigQueryTransientReasons = map[string]struct{}{
		"jobBackendError": {},
		"backendError":    {},
		"internalError":   {},
	}
)

func (e ErrorAction) String() string {
	return string(e)
}

type ErrorSource string

const (
	ErrorSourceClickHouse      ErrorSource = "clickhouse"
	ErrorSourcePostgres        ErrorSource = "postgres"
	ErrorSourceCockroachDB     ErrorSource = "cockroachdb"
	ErrorSourceMySQL           ErrorSource = "mysql"
	ErrorSourceMongoDB         ErrorSource = "mongodb"
	ErrorSourceBigQuery        ErrorSource = "bigquery"
	ErrorSourceGCS             ErrorSource = "gcs"
	ErrorSourceS3              ErrorSource = "s3"
	ErrorSourcePostgresCatalog ErrorSource = "postgres_catalog"
	ErrorSourceSSH             ErrorSource = "ssh_tunnel"
	ErrorSourceNet             ErrorSource = "net"
	ErrorSourceTemporal        ErrorSource = "temporal"
	ErrorSourceOther           ErrorSource = "other"
)

func (e ErrorSource) String() string {
	return string(e)
}

type AdditionalErrorAttributeKey string

func (e AdditionalErrorAttributeKey) String() string {
	return string(e)
}

const (
	ErrorAttributeKeyTable      AdditionalErrorAttributeKey = "errorAdditionalAttributeTable"
	ErrorAttributeKeyColumn     AdditionalErrorAttributeKey = "errorAdditionalAttributeColumn"
	ErrorAttributeKeyConstraint AdditionalErrorAttributeKey = "errorAdditionalAttributeConstraint"
)

type ErrorInfo struct {
	AdditionalAttributes map[AdditionalErrorAttributeKey]string
	Source               ErrorSource
	Code                 string
}

func unknownErrorInfo(source ErrorSource) ErrorInfo {
	return ErrorInfo{Source: source, Code: "UNKNOWN"}
}

type ErrorClass struct {
	Class  string
	action ErrorAction
}

var (
	ErrorNotifyDestinationModified = ErrorClass{
		Class: "NOTIFY_DESTINATION_MODIFIED", action: NotifyUser,
	}
	ErrorNotifyOOM = ErrorClass{
		Class: "NOTIFY_OOM", action: NotifyUser,
	}
	ErrorNotifyMVOrView = ErrorClass{
		Class: "NOTIFY_MV_OR_VIEW", action: NotifyUser,
	}
	ErrorNotifyConnectivity = ErrorClass{
		Class: "NOTIFY_CONNECTIVITY", action: NotifyUser,
	}
	ErrorNotifyOOMSource = ErrorClass{
		Class: "NOTIFY_OOM_SOURCE", action: NotifyUser,
	}
	ErrorNotifySlotInvalid = ErrorClass{
		Class: "NOTIFY_SLOT_INVALID", action: NotifyUser,
	}
	ErrorNotifyBinlogInvalid = ErrorClass{
		Class: "NOTIFY_BINLOG_INVALID", action: NotifyUser,
	}
	// CockroachDB changefeed cannot resume (cursor past the GC threshold, or a
	// watched table truncated/dropped); only the user can fix it, via resync
	ErrorNotifyChangefeedInvalid = ErrorClass{
		Class: "NOTIFY_CHANGEFEED_INVALID", action: NotifyUser,
	}
	ErrorNotifyBinlogEventExceededMaxAllowedPacket = ErrorClass{
		Class: "NOTIFY_BINLOG_EVENT_EXCEEDED_MAX_ALLOWED_PACKET", action: NotifyUser,
	}
	ErrorNotifyBinlogPartialRowEventUnsupported = ErrorClass{
		Class: "NOTIFY_BINLOG_PARTIAL_ROW_EVENT_UNSUPPORTED", action: NotifyUser,
	}
	ErrorNotifyBinlogPartialJsonUnsupported = ErrorClass{
		Class: "NOTIFY_BINLOG_PARTIAL_JSON_UNSUPPORTED", action: NotifyUser,
	}
	ErrorNotifyMySQLCompressedColumnUnsupported = ErrorClass{
		Class: "NOTIFY_MYSQL_COMPRESSED_COLUMN_UNSUPPORTED", action: NotifyUser,
	}
	ErrorNotifyMySQLSecureTransportRequired = ErrorClass{
		Class: "NOTIFY_MYSQL_SECURE_TRANSPORT_REQUIRED", action: NotifyUser,
	}
	ErrorNotifyBinlogRowMetadataInvalid = ErrorClass{
		Class: "NOTIFY_BINLOG_ROW_METADATA_INVALID", action: NotifyUser,
	}
	ErrorNotifyBadGTIDSetup = ErrorClass{
		Class: "NOTIFY_BAD_MULTISOURCE_GTID_SETUP", action: NotifyUser,
	}
	ErrorNotifySourceTableMissing = ErrorClass{
		Class: "NOTIFY_SOURCE_TABLE_MISSING", action: NotifyUser,
	}
	ErrorNotifyBadSourceTableReplicaIdentity = ErrorClass{
		Class: "NOTIFY_BAD_POSTGRES_TABLE_REPLICA_IDENTITY", action: NotifyUser,
	}
	ErrorNotifyPublicationMissing = ErrorClass{
		Class: "NOTIFY_PUBLICATION_MISSING", action: NotifyUser,
	}
	ErrorNotifyTablesNotInPublication = ErrorClass{
		Class: "NOTIFY_TABLES_NOT_IN_PUBLICATION", action: NotifyUser,
	}
	ErrorNotifyReplicationSlotMissing = ErrorClass{
		Class: "NOTIFY_REPLICATION_SLOT_MISSING", action: NotifyUser,
	}
	ErrorNotifyIncreaseLogicalDecodingWorkMem = ErrorClass{
		Class: "NOTIFY_INCREASE_LOGICAL_DECODING_WORK_MEM", action: NotifyUser,
	}
	ErrorUnsupportedDatatype = ErrorClass{
		Class: "NOTIFY_UNSUPPORTED_DATATYPE", action: NotifyUser,
	}
	ErrorNotifyInvalidSortKey = ErrorClass{
		Class: "NOTIFY_INVALID_SORT_KEY", action: NotifyUser,
	}
	ErrorNotifyInvalidSnapshotIdentifier = ErrorClass{
		Class: "NOTIFY_INVALID_SNAPSHOT_IDENTIFIER", action: NotifyUser,
	}
	ErrorNotifySnapshotNoProgress = ErrorClass{
		Class: "NOTIFY_SNAPSHOT_NO_PROGRESS", action: NotifyUser,
	}
	ErrorNotifyInvalidEnumValue = ErrorClass{
		Class: "NOTIFY_INVALID_ENUM_VALUE", action: NotifyUser,
	}
	ErrorNotifyConstraintViolation = ErrorClass{
		Class: "NOTIFY_CONSTRAINT_VIOLATION", action: NotifyUser,
	}
	// The pg_dump automated schema migration failed because the destination is missing an extension
	// that the source schema depends on; the user must install it on the destination.
	ErrorNotifyPostgresExtensionNotAvailable = ErrorClass{
		Class: "NOTIFY_POSTGRES_EXTENSION_NOT_AVAILABLE", action: NotifyUser,
	}
	// The pg_dump automated schema migration failed because the destination already has an object that the
	// source schema creates; psql runs in a single transaction, so this is pre-existing destination state that
	// the user must drop or migrate manually.
	ErrorNotifyPostgresSchemaMigrationObjectExists = ErrorClass{
		Class: "NOTIFY_POSTGRES_SCHEMA_MIGRATION_OBJECT_EXISTS", action: NotifyUser,
	}
	ErrorNotifyGeneratedAlwaysColumn = ErrorClass{
		Class: "NOTIFY_GENERATED_ALWAYS_COLUMN", action: NotifyUser,
	}
	ErrorNotifyInvalidSynchronizedStandbySlots = ErrorClass{
		Class: "NOTIFY_INVALID_SYNCHRONIZED_STANDBY_SLOTS", action: NotifyUser,
	}
	ErrorNotifySnapshotExportDisabled = ErrorClass{
		Class: "NOTIFY_SNAPSHOT_EXPORT_DISABLED", action: NotifyUser,
	}
	ErrorNotifyTerminate = ErrorClass{
		Class: "NOTIFY_TERMINATE", action: NotifyUser,
	}
	ErrorNotifyReplicationStandbySetup = ErrorClass{
		Class: "NOTIFY_REPLICATION_STANDBY_SETUP", action: NotifyUser,
	}
	ErrorNotifyLogicalDecodingStandbyNotSupported = ErrorClass{
		Class: "NOTIFY_LOGICAL_DECODING_STANDBY_NOT_SUPPORTED", action: NotifyUser,
	}
	ErrorInternal = ErrorClass{
		Class: "INTERNAL", action: NotifyTelemetry,
	}
	ErrorDropFlow = ErrorClass{
		Class: "DROP_FLOW", action: NotifyTelemetry,
	}
	ErrorIgnoreEOF = ErrorClass{
		Class: "IGNORE_EOF", action: Ignore,
	}
	ErrorIgnoreConnTemporary = ErrorClass{
		Class: "IGNORE_CONN_TEMPORARY", action: Ignore,
	}
	ErrorIgnoreContextCancelled = ErrorClass{
		Class: "IGNORE_CONTEXT_CANCELLED", action: Ignore,
	}
	ErrorRetryRecoverable = ErrorClass{
		// These errors are generally recoverable, but need to be escalated if they persist
		Class: "ERROR_RETRY_RECOVERABLE", action: NotifyTelemetry,
	}
	ErrorInternalClickHouse = ErrorClass{
		Class: "INTERNAL_CLICKHOUSE", action: NotifyTelemetry,
	}
	ErrorLossyConversion = ErrorClass{
		Class: "WARNING_LOSSY_CONVERSION", action: NotifyUser,
	}
	ErrorUnsupportedSchemaChange = ErrorClass{
		Class: "NOTIFY_UNSUPPORTED_SCHEMA_CHANGE", action: NotifyUser,
	}
	// Postgres 16.9/17.5 etc. introduced a bug where certain workloads can cause logical replication to
	// request a memory allocation of >1GB, which is not allowed by Postgres. Fixed already, but we need to handle this error
	// https://github.com/postgres/postgres/commit/d87d07b7ad3b782cb74566cd771ecdb2823adf6a
	ErrorNotifyPostgresSlotMemalloc = ErrorClass{
		Class: "NOTIFY_POSTGRES_SLOT_MEMALLOC", action: NotifyUser,
	}
	// This RDS specific error is seen when we try to create a replication slot on a read-replica
	ErrNotifyPostgresCreatingSlotOnReader = ErrorClass{
		Class: "NOTIFY_POSTGRES_CREATING_SLOT_ON_READER", action: NotifyUser,
	}
	// Aurora keeps logical replication slots on the writer only, so an in-flight failover makes the
	// slot unusable until the new writer takes over
	// https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Appendix.PostgreSQL.CommonDBATasks.pglogical.handle-slots.html
	ErrorNotifyAuroraFailover = ErrorClass{
		Class: "NOTIFY_AURORA_FAILOVER", action: NotifyUser,
	}
	// Mongo specific, equivalent to slot invalidation in Postgres
	ErrorNotifyChangeStreamHistoryLost = ErrorClass{
		Class: "NOTIFY_CHANGE_STREAM_HISTORY_LOST", action: NotifyUser,
	}
	// DocumentDB caps open cursors per instance by instance class (30 on t3/t4g.medium)
	// https://docs.aws.amazon.com/documentdb/latest/devguide/limits.html#limits.instance
	ErrorNotifyTooManyCursorsOpened = ErrorClass{
		Class: "NOTIFY_TOO_MANY_CURSORS_OPENED", action: NotifyUser,
	}
	// BigQuery query CDC checkpoint fell out of the source table's time travel window,
	// so APPENDS()/CHANGES() can no longer read the history since it. Needs a resync.
	ErrorNotifyBigQueryTimeTravelExceeded = ErrorClass{
		Class: "NOTIFY_BIGQUERY_TIME_TRAVEL_EXCEEDED", action: NotifyUser,
	}
	ErrorNotifyPostgresLogicalMessageProcessing = ErrorClass{
		Class: "NOTIFY_POSTGRES_LOGICAL_MESSAGE_PROCESSING_ERROR", action: NotifyUser,
	}
	ErrorNotifyDDLReplication = ErrorClass{
		Class: "NOTIFY_DDL_REPLICATION", action: NotifyUser,
	}
	ErrorNotifyWalSegmentRemoved = ErrorClass{
		Class: "NOTIFY_WAL_SEGMENT_REMOVED", action: NotifyUser,
	}
	ErrorNotifyClickHouseSupportIsDisabledError = ErrorClass{
		Class: "NOTIFY_CLICKHOUSE_SUPPORT_IS_DISABLED_ERROR", action: NotifyUser,
	}
	ErrorNotifyTooManyPartsError = ErrorClass{
		Class: "NOTIFY_TOO_MANY_PARTS", action: NotifyUser,
	}
	ErrorNotifyClickHousePermissionsError = ErrorClass{
		Class: "NOTIFY_CLICKHOUSE_PERMISSIONS_ERROR", action: NotifyUser,
	}
	// Creating the destination table failed because a user-provided part of its definition
	// (e.g. a PARTITION BY/ORDER BY expression or a custom column type) is invalid,
	// such as referencing a column that does not exist in the normalized table
	// or has a wrong type (this is the only practical case where validation might not
	// caught the issues with PARTITION BY expressions).
	ErrorNotifyInvalidDestinationTableDefinition = ErrorClass{
		Class: "NOTIFY_INVALID_DESTINATION_TABLE_DEFINITION", action: NotifyUser,
	}
	// Catch-all for misc ClickHouse errors
	ErrorNotifyClickHouseError = ErrorClass{
		Class: "NOTIFY_CLICKHOUSE_ERROR", action: NotifyUser,
	}
	// Catch-all for unclassified errors
	ErrorOther = ErrorClass{
		// These are unclassified and should not be exposed
		Class: "OTHER", action: NotifyTelemetry,
	}
)

func (e ErrorClass) String() string {
	return e.Class
}

func (e ErrorClass) ErrorAction() ErrorAction {
	if e.action != "" {
		return e.action
	}
	return NotifyTelemetry
}

// withPostgresErrorAttributes adds the table, column and constraint that Postgres names in the error, so the user
// can tell which destination object to fix. Postgres fills these fields only for some errors (constraint and
// not-null violations, among others); a missing table or column is named only in the message.
func withPostgresErrorAttributes(errInfo ErrorInfo, pgErr *pgconn.PgError) ErrorInfo {
	attributes := make(map[AdditionalErrorAttributeKey]string, 3)
	if pgErr.TableName != "" {
		if pgErr.SchemaName != "" {
			attributes[ErrorAttributeKeyTable] = pgErr.SchemaName + "." + pgErr.TableName
		} else {
			attributes[ErrorAttributeKeyTable] = pgErr.TableName
		}
	}
	if pgErr.ColumnName != "" {
		attributes[ErrorAttributeKeyColumn] = pgErr.ColumnName
	}
	if pgErr.ConstraintName != "" {
		attributes[ErrorAttributeKeyConstraint] = pgErr.ConstraintName
	}
	if len(attributes) != 0 {
		errInfo.AdditionalAttributes = attributes
	}
	return errInfo
}

func GetErrorClass(ctx context.Context, err error) (ErrorClass, ErrorInfo) {
	var pgErr *pgconn.PgError
	if pgWalErr, ok := errors.AsType[*exceptions.PostgresWalError](err); ok {
		pgErr = pgconn.ErrorResponseToPgError(pgWalErr.UnderlyingError())
	}
	// CockroachDB shares the Postgres wire protocol and SQLSTATE codes; the
	// CockroachDB connector wraps its errors so they can be attributed to the
	// right source while reusing the Postgres code classification below.
	pgErrSource := ErrorSourcePostgres
	if _, ok := errors.AsType[*exceptions.CockroachDBError](err); ok {
		pgErrSource = ErrorSourceCockroachDB
	}
	var pgErrorInfo ErrorInfo
	if pgErrFromErr, ok := errors.AsType[*pgconn.PgError](err); pgErr != nil || ok {
		if pgErr == nil {
			pgErr = pgErrFromErr
		}
		pgErrorInfo = ErrorInfo{
			Source: pgErrSource,
			Code:   pgErr.Code,
		}

		if _, ok := errors.AsType[*exceptions.CatalogError](err); ok {
			errorClass := ErrorInternal
			if pgErr != nil {
				return errorClass, pgErrorInfo
			}
			return errorClass, unknownErrorInfo(ErrorSourcePostgresCatalog)
		}

		if _, ok := errors.AsType[*exceptions.DropFlowError](err); ok {
			errorClass := ErrorDropFlow
			if pgErr != nil {
				return errorClass, pgErrorInfo
			}
			// For now we are not making it as verbose, will take this up later
			return errorClass, unknownErrorInfo(ErrorSourceOther)
		}
	}

	if changefeedErr, ok := errors.AsType[*exceptions.CockroachChangefeedIrrecoverableError](err); ok {
		return ErrorNotifyChangefeedInvalid, ErrorInfo{
			Source: ErrorSourceCockroachDB,
			Code:   changefeedErr.Code,
		}
	}

	if errors.Is(err, context.Canceled) {
		// Generally happens during workflow cancellation
		return ErrorIgnoreContextCancelled, ErrorInfo{
			Source: ErrorSourceOther,
			Code:   "CONTEXT_CANCELLED",
		}
	}

	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, mysql.ErrBadConn) {
		// Usually seen in ClickHouse cloud during instance scale-up
		return ErrorIgnoreEOF, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   "EOF",
		}
	}

	if errors.Is(err, pgconn.ErrConnClosed) {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   "CONN_CLOSED",
		}
	}

	if errors.Is(err, shared.ErrTableDoesNotExist) {
		return ErrorNotifySourceTableMissing, ErrorInfo{
			Source: pgErrSource,
			Code:   "TABLE_DOES_NOT_EXIST",
		}
	}

	if _, ok := errors.AsType[*exceptions.ReplicaIdentityNothingError](err); ok {
		return ErrorNotifyBadSourceTableReplicaIdentity, ErrorInfo{
			Source: pgErrSource,
			Code:   "REPLICA_IDENTITY_NOTHING",
		}
	}

	if _, ok := errors.AsType[*exceptions.TablesNotInPublicationError](err); ok {
		return ErrorNotifyTablesNotInPublication, ErrorInfo{
			Source: pgErrSource,
			Code:   "TABLES_NOT_IN_PUBLICATION",
		}
	}

	if _, ok := errors.AsType[*exceptions.MissingPrimaryKeyError](err); ok {
		return ErrorNotifyBadSourceTableReplicaIdentity, ErrorInfo{
			Source: pgErrSource,
			Code:   "MISSING_PRIMARY_KEY",
		}
	}

	// ahead of the SQLSTATE switch below, so a statement the destination rejected keeps its DDL
	// code, and after the checks above, so a dropped connection under it is still retried
	if ddlErr, ok := errors.AsType[*exceptions.DDLReplicationError](err); ok {
		code := "DDL_REPLICATION_NOTICE"
		if ddlErr.Blocking {
			code = "DDL_REPLICATION_BLOCKED"
		}
		return ErrorNotifyDDLReplication, ErrorInfo{Source: ErrorSourcePostgres, Code: code}
	}

	if _, ok := errors.AsType[*exceptions.PostgresLogicalMessageProcessingError](err); ok {
		return ErrorNotifyPostgresLogicalMessageProcessing, ErrorInfo{
			Source: pgErrSource,
			Code:   "LOGICAL_MESSAGE_PROCESSING_ERROR",
		}
	}

	if _, ok := errors.AsType[*exceptions.PublicationMissingError](err); ok {
		return ErrorNotifyPublicationMissing, ErrorInfo{
			Source: pgErrSource,
			Code:   "irrecoverable_publication_missing",
		}
	}

	if _, ok := errors.AsType[*exceptions.SlotMissingError](err); ok {
		return ErrorNotifyReplicationSlotMissing, ErrorInfo{
			Source: pgErrSource,
			Code:   "irrecoverable_slot_missing",
		}
	}

	if _, ok := errors.AsType[*exceptions.ReplStateDesyncError](err); ok {
		return ErrorOther, ErrorInfo{
			Source: pgErrSource,
			Code:   "desync",
		}
	}

	if peerCreateError, ok := errors.AsType[*exceptions.PeerCreateError](err); ok {
		if errors.Is(peerCreateError, context.DeadlineExceeded) {
			return ErrorNotifyConnectivity, ErrorInfo{
				Source: ErrorSourceOther,
				Code:   "CONTEXT_DEADLINE_EXCEEDED",
			}
		}
		if errors.Is(peerCreateError, syscall.ECONNRESET) {
			return ErrorNotifyConnectivity, ErrorInfo{
				Source: ErrorSourceNet,
				Code:   syscall.ECONNRESET.Error(),
			}
		}
	}

	if sshDialErr, ok := errors.AsType[*exceptions.SSHTunnelDialError](err); ok {
		errInfo := ErrorInfo{
			Source: ErrorSourceSSH,
			Code:   "TUNNEL_DIAL_ERROR",
		}
		switch {
		case sshDialErr.Retryable:
			return ErrorRetryRecoverable, errInfo
		case errors.Is(sshDialErr, net.ErrClosed) ||
			strings.HasSuffix(sshDialErr.Error(), "use of closed network connection"):
			// We force-closed our own tunnel (syncer.Close hung / keepalive failure) and then
			// dialed on the dead client. Transient and self-heals on reconnect.
			return ErrorRetryRecoverable, errInfo
		default:
			// SSH server rejected the forwarded connection to the source
			return ErrorNotifyConnectivity, errInfo
		}
	}

	// Keepalive failure
	if _, ok := errors.AsType[*exceptions.SSHTunnelClosedError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceSSH,
			Code:   "TUNNEL_CONNECTION_CLOSED",
		}
	}

	// An SSH-tunneled connection that goes bad (e.g. keepalive failure) is wrapped explicitly.
	if _, ok := errors.AsType[*exceptions.SSHTunnelConnectionError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceSSH,
			Code:   "TUNNEL_CONNECTION_LOST",
		}
	}

	// Other connection reset errors can mostly be ignored
	if errors.Is(err, syscall.ECONNRESET) {
		return ErrorIgnoreConnTemporary, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   syscall.ECONNRESET.Error(),
		}
	}

	if errors.Is(err, net.ErrClosed) || strings.HasSuffix(err.Error(), "use of closed network connection") {
		return ErrorIgnoreConnTemporary, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   "net.ErrClosed",
		}
	}

	if netErr, ok := errors.AsType[*net.OpError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   netErr.Err.Error(),
		}
	}

	if _, ok := errors.AsType[*exceptions.SSHTunnelSetupError](err); ok {
		return ErrorNotifyConnectivity, unknownErrorInfo(ErrorSourceSSH)
	}

	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   "net.DNSError",
		}
	}

	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   "tls.CertificateVerificationError",
		}
	}

	// Non-TLS bytes arrived on an established TLS connection; reconnecting recovers.
	// https://github.com/golang/go/blob/go1.25.0/src/crypto/tls/conn.go#L658-L663
	if tlsErr, ok := errors.AsType[tls.RecordHeaderError](err); ok &&
		strings.HasPrefix(tlsErr.Msg, "received record with version") {
		// Log the full header to see what arrived instead of TLS.
		internal.LoggerFromCtx(ctx).Warn("TLS record header with unexpected version",
			slog.String("recordHeader", hex.EncodeToString(tlsErr.RecordHeader[:])))
		return ErrorRetryRecoverable, ErrorInfo{
			Source: ErrorSourceNet,
			Code:   "tls.RecordHeaderError",
		}
	}

	if temporalErr, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		switch exceptions.ApplicationErrorType(temporalErr.Type()) {
		case exceptions.ApplicationErrorTypeIrrecoverableInvalidSnapshot:
			return ErrorNotifyInvalidSnapshotIdentifier, ErrorInfo{
				Source: pgErrSource,
				Code:   temporalErr.Type(),
			}
		case exceptions.ApplicationErrorTypeIrrecoverableCouldNotImportSnapshot:
			return ErrorNotifyInvalidSnapshotIdentifier, ErrorInfo{
				Source: pgErrSource,
				Code:   temporalErr.Type(),
			}
		case exceptions.ApplicationErrorTypeIrrecoverableMissingTables:
			return ErrorNotifySourceTableMissing, ErrorInfo{
				Source: pgErrSource,
				Code:   temporalErr.Type(),
			}
		case exceptions.ApplicationErrorTypeIrrecoverableExistingSlot:
			return ErrorNotifyConnectivity, ErrorInfo{
				Source: pgErrSource,
				Code:   temporalErr.Type(),
			}
		case exceptions.ApplicationErrorTypeIrrecoverableSnapshotNoProgress:
			return ErrorNotifySnapshotNoProgress, ErrorInfo{
				Source: ErrorSourceOther,
				Code:   temporalErr.Type(),
			}
		}
		// Just in case we forget to classify some irrecoverable errors
		if _, irrecoverable := exceptions.IrrecoverableApplicationErrorTypesMap[temporalErr.Type()]; irrecoverable {
			return ErrorNotifyConnectivity, ErrorInfo{
				Source: ErrorSourceTemporal,
				Code:   temporalErr.Type(),
			}
		}
		return ErrorOther, ErrorInfo{
			Source: ErrorSourceTemporal,
			Code:   temporalErr.Type(),
		}
	}

	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return ErrorNotifyConnectivity, unknownErrorInfo(pgErrSource)
	}

	// Consolidated PostgreSQL error handling
	if pgErr != nil {
		// Normalize only runs statements against the destination (catalog errors are wrapped in CatalogError and
		// handled above), so a Postgres error inside a NormalizationError comes from the destination.
		// A missing table, column, function or operator there, or a column whose type no longer accepts what
		// normalize writes, means the destination schema no longer matches what the mirror created.
		// The normalize loop keeps retrying, so the mirror recovers once the user fixes the destination.
		// Outside normalize these codes keep their meaning below: e.g. a missing table on the source is connectivity.
		if _, ok := errors.AsType[*exceptions.NormalizationError](err); ok {
			switch pgErr.Code {
			case pgerrcode.UndefinedTable, // relation "public.orders" does not exist
				pgerrcode.UndefinedColumn,   // column "status" of relation "orders" does not exist
				pgerrcode.UndefinedFunction, // operator does not exist: integer = text
				pgerrcode.DatatypeMismatch:  // column "status" is of type integer but expression is of type text
				return ErrorNotifyDestinationModified, withPostgresErrorAttributes(pgErrorInfo, pgErr)
			}
		}

		switch pgErr.Code {
		case pgerrcode.InvalidAuthorizationSpecification,
			pgerrcode.InvalidPassword,
			pgerrcode.InsufficientPrivilege,
			pgerrcode.UndefinedTable,
			pgerrcode.CannotConnectNow,
			pgerrcode.ConfigurationLimitExceeded,
			pgerrcode.DiskFull,
			pgerrcode.DuplicateFile:
			return ErrorNotifyConnectivity, pgErrorInfo

		case pgerrcode.UndefinedObject:
			// Check for publication does not exist error
			if PostgresPublicationDoesNotExistRe.MatchString(pgErr.Message) {
				return ErrorNotifyPublicationMissing, pgErrorInfo
			}
			if PostgresSnapshotDoesNotExistRe.MatchString(pgErr.Message) {
				return ErrorNotifyInvalidSnapshotIdentifier, pgErrorInfo
			}
			return ErrorNotifyConnectivity, pgErrorInfo

		case pgerrcode.AdminShutdown, pgerrcode.IdleSessionTimeout:
			return ErrorNotifyTerminate, pgErrorInfo

		case pgerrcode.UndefinedFile:
			// Handle WAL segment removed errors
			// It either shows up once then disappears
			// (quirk in some PG installs where replication can try read a segment that hasn't been created yet)
			// or shows up and persists
			// NotifyUser with repeat threshold accommodates both
			if PostgresWalSegmentRemovedRe.MatchString(pgErr.Message) {
				return ErrorNotifyWalSegmentRemoved, pgErrorInfo
			}
			// Handles missing spill-to-disk file during logical decoding (transient error)
			if PostgresSpillFileMissingRe.MatchString(pgErr.Message) {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			//nolint:lll
			// Transient failure creating or renaming a logical decoding snapshot temp file, recovers on retry.
			// The serialize path opens the temp file with O_CREAT, so ENOENT means pg_logical/snapshots itself went away.
			// https://github.com/postgres/postgres/blob/1416f304d2c9514fe65f112514accc9b653902ad/src/backend/replication/logical/snapbuild.c#L1814-L1821
			if PostgresCouldNotOpenSnapshotRe.MatchString(pgErr.Message) ||
				PostgresCouldNotRenameSnapshotRe.MatchString(pgErr.Message) {
				return ErrorRetryRecoverable, pgErrorInfo
			}

		case pgerrcode.InternalError:
			// Handle logical decoding error in ReorderBufferPreserveLastSpilledSnapshot routine
			if strings.HasPrefix(pgErr.Message, "Internal error encountered during logical decoding of aborted sub-transaction") &&
				strings.Contains(pgErr.Hint, "increase logical_decoding_work_mem") {
				return ErrorNotifyIncreaseLogicalDecodingWorkMem, pgErrorInfo
			}

			// Handle reorderbuffer spill file and stale file handle errors
			if strings.HasPrefix(pgErr.Message, "could not read from reorderbuffer spill file") ||
				(strings.HasPrefix(pgErr.Message, "could not stat file ") &&
					strings.HasSuffix(pgErr.Message, "Stale file handle")) ||
				// Below error is transient and Aurora Specific
				strings.HasPrefix(pgErr.Message, "Internal error encountered during logical decoding") ||
				//nolint:lll
				// Handle missing record during logical decoding
				// https://github.com/postgres/postgres/blob/a0c7b765372d949cec54960dafcaadbc04b3204e/src/backend/access/transam/xlogreader.c#L921
				strings.HasPrefix(pgErr.Message, "could not find record while sending logically-decoded data") {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// Handle WAL segment removed errors
			// It either shows up once then disappears
			// (quirk in some PG installs where replication can try read a segment that hasn't been created yet)
			// or shows up and persists
			// NotifyUser with repeat threshold accommodates both
			if PostgresWalSegmentRemovedRe.MatchString(pgErr.Message) {
				return ErrorNotifyWalSegmentRemoved, pgErrorInfo
			}

			// Handle Neon quota exceeded errors
			if strings.Contains(pgErr.Message,
				"Your account or project has exceeded the compute time quota. Upgrade your plan to increase limits.") {
				return ErrorNotifyConnectivity, pgErrorInfo
			}

			// Handle Neon disk quota exceeded errors
			if strings.Contains(pgErr.Message, "Disk quota exceeded") {
				return ErrorNotifyConnectivity, pgErrorInfo
			}

			// Handle Neon's custom WAL reading error
			if pgErr.Routine == "NeonWALPageRead" {
				if strings.Contains(pgErr.Message, "server closed the connection unexpectedly") {
					return ErrorNotifyConnectivity, pgErrorInfo
				}
				if strings.Contains(pgErr.Message, "lost synchronization with server") {
					return ErrorRetryRecoverable, pgErrorInfo
				}
				if PostgresNeonDonorWalLaggingRe.MatchString(pgErr.Message) {
					return ErrorRetryRecoverable, pgErrorInfo
				}
			}

			if strings.Contains(pgErr.Message, "invalid memory alloc request size") {
				return ErrorNotifyPostgresSlotMemalloc, pgErrorInfo
			}

			// Usually a single occurrence then reconnect immediately helps
			if strings.Contains(pgErr.Message, "pfree called with invalid pointer") {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// Transient reorderbuffer spill file restoration failure (e.g. "Resource temporarily unavailable")
			if PostgresSpillFileMissingRe.MatchString(pgErr.Message) {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// Same transient snapshot temp file failure as under UndefinedFile above, which some
			// providers report as an internal error instead of a file access error.
			if PostgresCouldNotOpenSnapshotRe.MatchString(pgErr.Message) ||
				PostgresCouldNotRenameSnapshotRe.MatchString(pgErr.Message) {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// Shared invalidation message corruption - usually transient, reconnect helps
			// https://github.com/postgres/postgres/blob/e82e9aaa6a2942505c2c328426778787e4976ea6/src/backend/utils/cache/inval.c#L901
			if strings.Contains(pgErr.Message, "unrecognized SI message ID:") {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			if strings.Contains(pgErr.Message, "Create the replication slot from the writer node instead") {
				return ErrNotifyPostgresCreatingSlotOnReader, pgErrorInfo
			}

			// Transient failure renaming the replication slot state file, recovers when replication restarts
			// https://github.com/postgres/postgres/blob/1416f304d2c9514fe65f112514accc9b653902ad/src/backend/replication/slot.c#L2187
			if pgErr.Routine == "SaveSlotToPath" && strings.Contains(pgErr.Message, "could not rename file") {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// low-level Postgres memory management bug, single occurrence and fixed by retry
			if pgErr.Routine == "GenerationFree" && strings.Contains(pgErr.Message, "could not find block containing chunk") {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// Fall through for other internal errors
			return ErrorOther, pgErrorInfo

		case pgerrcode.DataCorrupted:
			// Observed transient error on Aurora during a failover (evident by a subsequent transient error on retry:
			// "ERROR: replication slots cannot be used on RO (Read Only) node (SQLSTATE 55000)" that auto-recovered)
			if pgErr.Routine == "WALReadRaiseError" && strings.Contains(pgErr.Message, "could not read from log segment") {
				return ErrorRetryRecoverable, pgErrorInfo
			}
			return ErrorOther, pgErrorInfo
		case pgerrcode.ObjectNotInPrerequisiteState:
			// the GUC names in this message are unquoted on PG16, quoted from PG17 on, and renamed to
			// "effective_wal_level" on PG19, so only the prefix is stable across versions
			// https://github.com/postgres/postgres/blob/REL_16_10/src/backend/replication/logical/logical.c#L140
			// https://github.com/postgres/postgres/blob/REL_17_6/src/backend/replication/logical/logical.c#L143
			if strings.Contains(pgErr.Message, "logical decoding on standby requires") {
				return ErrorNotifyReplicationStandbySetup, pgErrorInfo
			}

			// same underlying error but different messages, depending on PG version
			if strings.Contains(pgErr.Message, "cannot read from logical replication slot") || // PG13-17
				strings.Contains(pgErr.Message, "can no longer get changes from replication slot") || // PG13-17
				strings.Contains(pgErr.Message, "could not import the requested snapshot") || // All
				strings.Contains(pgErr.Message, "can no longer access replication slot") { // PG18
				return ErrorNotifySlotInvalid, pgErrorInfo
			}

			if strings.Contains(pgErr.Message,
				`specified in parameter "synchronized_standby_slots" does not have active_pid`) {
				return ErrorRetryRecoverable, pgErrorInfo
			}

			// this can't happen for slots we created
			// from our perspective, the slot is missing
			if strings.Contains(pgErr.Message, "was not created in this database") {
				return ErrorNotifyReplicationSlotMissing, pgErrorInfo
			}

			// Aurora failover: reader was promoted, slot can't be used on old RO node
			if strings.Contains(pgErr.Message, "replication slots cannot be used on RO (Read Only) node") {
				return ErrorNotifyAuroraFailover, pgErrorInfo
			}

		case pgerrcode.ReadOnlySQLTransaction:
			// A server still in recovery forces every transaction read-only regardless of what the client asked for,
			// https://github.com/postgres/postgres/blob/b4dfae2ffac25ea6caf116091b5ed15e140ddfc0/src/backend/access/transam/xact.c#L2164
			// and the check runs before the command's own ownership check, so this is never a privilege problem:
			// https://github.com/postgres/postgres/blob/b4dfae2ffac25ea6caf116091b5ed15e140ddfc0/src/backend/tcop/utility.c#L409
			// A failover that leaves the endpoint on a not-yet-promoted node therefore rejects publication DDL
			// until promotion completes, and the same statement then succeeds.
			// Scoped to this message on purpose: we open read-only transactions ourselves for QRep reads,
			// so a bare 25006 branch would hide a write wrongly issued inside one of those.
			if strings.Contains(pgErr.Message, "cannot execute ALTER PUBLICATION in a read-only transaction") {
				return ErrorRetryRecoverable, pgErrorInfo
			}
			// Every other read-only statement keeps the labels the switch default would have given it
			return ErrorOther, pgErrorInfo

		case pgerrcode.InvalidParameterValue:
			if strings.Contains(pgErr.Message, "invalid snapshot identifier") {
				return ErrorNotifyInvalidSnapshotIdentifier, pgErrorInfo
			}

			if strings.Contains(pgErr.Message, "synchronized_standby_slots") {
				return ErrorNotifyInvalidSynchronizedStandbySlots, pgErrorInfo
			}

		case pgerrcode.InvalidTextRepresentation:
			// e.g. `invalid input value for enum pr_status: "closed"` when source
			// has an enum label that the destination's enum type is missing.
			if strings.Contains(pgErr.Message, "invalid input value for enum") {
				return ErrorNotifyInvalidEnumValue, pgErrorInfo
			}

		case pgerrcode.CheckViolation, pgerrcode.UniqueViolation, pgerrcode.NotNullViolation,
			pgerrcode.ForeignKeyViolation, pgerrcode.ExclusionViolation:
			// Destination constraint that the source data does not satisfy,
			// e.g. `null value in column "clientId" of relation "CarePlan" violates not-null constraint`.
			// Only writes raise these, and a mirror writes rows only to the destination.
			// Normalize applies each table's changes separately, so a foreign key between two mirrored tables can fail
			// even when the source data is consistent; the fix is still on the destination constraint.
			return ErrorNotifyConstraintViolation, withPostgresErrorAttributes(pgErrorInfo, pgErr)

		case pgerrcode.GeneratedAlways:
			// Destination has a GENERATED ALWAYS column, so an explicit value from the source is rejected
			// e.g. `cannot insert a non-DEFAULT value into column "id"`
			return ErrorNotifyGeneratedAlwaysColumn, withPostgresErrorAttributes(pgErrorInfo, pgErr)

		case pgerrcode.TooManyConnections, // Maybe we can return something else?
			pgerrcode.ConnectionException,
			pgerrcode.ConnectionDoesNotExist,
			pgerrcode.ConnectionFailure,
			pgerrcode.SQLClientUnableToEstablishSQLConnection,
			pgerrcode.SQLServerRejectedEstablishmentOfSQLConnection,
			pgerrcode.ProtocolViolation:
			return ErrorNotifyConnectivity, pgErrorInfo

		case pgerrcode.OutOfMemory:
			return ErrorNotifyOOMSource, pgErrorInfo

		case pgerrcode.QueryCanceled:
			return ErrorNotifyConnectivity, pgErrorInfo

		case pgerrcode.FeatureNotSupported:
			if strings.Contains(pgErr.Message, "logical decoding cannot be used while in recovery") {
				return ErrorNotifyLogicalDecodingStandbyNotSupported, pgErrorInfo
			}

		case pgerrcode.SyntaxError:
			if strings.Contains(pgErr.Message, "ysql_enable_pg_export_snapshot") {
				return ErrorNotifySnapshotExportDisabled, pgErrorInfo
			}

		case pgerrcode.DeadlockDetected,
			pgerrcode.SerializationFailure,
			pgerrcode.IdleInTransactionSessionTimeout:
			return ErrorRetryRecoverable, pgErrorInfo
		default:
			return ErrorOther, pgErrorInfo
		}
	}

	if myErr, ok := errors.AsType[*mysql.MyError](err); ok {
		// https://mariadb.com/docs/server/reference/error-codes/mariadb-error-code-reference
		// Error code < 1000 indicates OS-level errors being passed through MySQL's error reporting system
		myErrorInfo := ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   strconv.Itoa(int(myErr.Code)),
		}
		switch myErr.Code {
		case 14: // EE_CANT_CHSIZE, e.g. "Can't change size of file (OS errno 28 - No space left on device)"
			// source disk is full, only the customer can free up space
			if strings.Contains(strings.ToLower(myErr.Message), "no space left on device") {
				return ErrorNotifyConnectivity, myErrorInfo
			}
			return ErrorOther, myErrorInfo
		case 29: // EE_FILENOTFOUND
			if MySqlRdsBinlogFileNotFoundRe.MatchString(myErr.Message) {
				return ErrorNotifyBinlogInvalid, myErrorInfo
			}
			return ErrorNotifyConnectivity, myErrorInfo
		case 1037, 1038, 1041, 3015: // ER_OUTOFMEMORY, ER_OUT_OF_SORTMEMORY, ER_OUT_OF_RESOURCES, ER_ENGINE_OUT_OF_MEMORY
			return ErrorNotifyOOMSource, myErrorInfo
		case 1021, // ER_DISK_FULL
			1040, // ER_CON_COUNT_ERROR
			1044, // ER_DBACCESS_DENIED_ERROR
			1045, // ER_ACCESS_DENIED_ERROR
			1049, // ER_BAD_DB_ERROR
			1051, // ER_BAD_TABLE_ERROR
			1053, // ER_SERVER_SHUTDOWN
			1094, // ER_NO_SUCH_THREAD
			1102, // ER_WRONG_DB_NAME
			1103, // ER_WRONG_TABLE_NAME
			1109, // ER_UNKNOWN_TABLE
			1119, // ER_STACK_OVERRUN
			1129, // ER_HOST_IS_BLOCKED
			1130, // ER_HOST_NOT_PRIVILEGED
			1133, // ER_PASSWORD_NO_MATCH
			1135, // ER_CANT_CREATE_THREAD
			1152, // ER_ABORTING_CONNECTION
			1194, // ER_CRASHED_ON_USAGE
			1195, // ER_CRASHED_ON_REPAIR
			1226, // ER_USER_LIMIT_REACHED
			1827, // ER_PASSWORD_FORMAT
			3032, // ER_SERVER_OFFLINE_MODE
			3118, // ER_ACCOUNT_HAS_BEEN_LOCKED
			4151: // ER_ACCOUNT_HAS_BEEN_LOCKED (MariaDB)
			return ErrorNotifyConnectivity, myErrorInfo
		case 9001:
			// 9001 could be a ProxySQL connection timeout, or it could be something else from another
			// middle entity that should fall through to other.
			if strings.Contains(myErr.Message, "connect timeout reached") {
				return ErrorNotifyConnectivity, myErrorInfo
			}
			return ErrorOther, myErrorInfo
		case 3159: // ER_SECURE_TRANSPORT_REQUIRED
			// The source rejects the handshake because the pipe connects without TLS while the server sets
			// require_secure_transport=ON. https://dev.mysql.com/doc/refman/8.4/en/server-system-variables.html#sysvar_require_secure_transport
			return ErrorNotifyMySQLSecureTransportRequired, myErrorInfo
		case 1236: // ER_MASTER_FATAL_ERROR_READING_BINLOG
			// A single binlog event larger than the replica's max_allowed_packet aborts the binlog stream read
			if strings.Contains(myErr.Message, "max_allowed_packet") {
				return ErrorNotifyBinlogEventExceededMaxAllowedPacket, myErrorInfo
			}
			return ErrorNotifyBinlogInvalid, myErrorInfo
		case 1373: // ER_UNKNOWN_TARGET_BINLOG
			return ErrorNotifyBinlogInvalid, myErrorInfo
		case 1105: // ER_UNKNOWN_ERROR
			// RDS Aurora MySQL specific errors due to "Zero Downtime Patch" or "Zero Downtime Restart"
			// https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraMySQL.Updates.ZDP.html
			if myErr.State == "HY000" &&
				strings.HasPrefix(myErr.Message, "The last transaction was aborted due to") &&
				strings.HasSuffix(myErr.Message, "Please retry.") {
				return ErrorRetryRecoverable, myErrorInfo
			}
			return ErrorOther, myErrorInfo
		case 1146: // ER_NO_SUCH_TABLE
			return ErrorNotifySourceTableMissing, myErrorInfo
		case 1943: // ER_DUPLICATE_GTID_DOMAIN (MariaDB)
			return ErrorNotifyBadGTIDSetup, myErrorInfo
		case 5, // ERR_OUT_OF_MEMORY
			1205, // ER_LOCK_WAIT_TIMEOUT, transient lock contention on source
			1317: // ER_QUERY_INTERRUPTED
			return ErrorRetryRecoverable, myErrorInfo
		default:
			return ErrorOther, myErrorInfo
		}
	}

	if mongoCmdErr, ok := errors.AsType[mongo.CommandError](err); ok {
		mongoErrorInfo := ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   strconv.Itoa(int(mongoCmdErr.Code)),
		}

		if mongoCmdErr.HasErrorMessage("connection reset by peer") {
			return ErrorRetryRecoverable, mongoErrorInfo
		}

		if mongoCmdErr.HasErrorMessage(MongoIncompleteReadOfMessageHeader) {
			return ErrorRetryRecoverable, mongoErrorInfo
		}

		// The driver closes a connection whose socket write failed, so the retry runs on a new one.
		// https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/x/mongo/driver/topology/connection.go#L420-L429
		if mongoCmdErr.HasErrorMessage(MongoUnableToWriteWireMessage) {
			return ErrorRetryRecoverable, mongoErrorInfo
		}

		// this often happens on Mongo Atlas as part of maintenance and should recover
		// (ShutdownInProgress code should be 91, but we have observed 0 in the past, so string match to be safe)
		// The message differs between mongod and mongos, so only the code name is matched.
		if mongoCmdErr.HasErrorMessage(MongoShutdownInProgress) {
			return ErrorIgnoreConnTemporary, mongoErrorInfo
		}

		// This should recover, but we notify if exceed default threshold
		if mongoCmdErr.HasErrorLabel(driver.TransientTransactionError) {
			return ErrorNotifyConnectivity, mongoErrorInfo
		}

		// TLS handshake failures during connection checkout is typically retryable. We've observed
		// Atlas briefly serving a mismatched cert/key pair during rolling cert rotation that auto-recovers
		if strings.Contains(err.Error(), MongoTLSInvalidServerCertSignature) {
			return ErrorRetryRecoverable, mongoErrorInfo
		}

		// https://www.mongodb.com/docs/manual/reference/error-codes/
		switch mongoCmdErr.Code {
		case 2: // BadValue
			// DocumentDB reports open-cursor limit as BadValue
			if mongoCmdErr.HasErrorMessage(MongoTooManyCursorsOpened) {
				return ErrorNotifyTooManyCursorsOpened, mongoErrorInfo
			}
			return ErrorOther, mongoErrorInfo
		case 6: // HostUnreachable
			return ErrorRetryRecoverable, mongoErrorInfo
		case 9: // FailedToParse
			if mongoCmdErr.HasErrorMessage(MongoInvalidResumeToken) {
				return ErrorNotifyChangeStreamHistoryLost, mongoErrorInfo
			}
			return ErrorOther, mongoErrorInfo
		case 13: // Unauthorized
			return ErrorNotifyConnectivity, mongoErrorInfo
		case 18: // AuthenticationFailed
			return ErrorNotifyConnectivity, mongoErrorInfo
		case 29: // NonExistentPath
			// observed with message "Socket IO error" on change streams, recovers on retry
			if mongoCmdErr.HasErrorMessage(MongoSocketIOError) {
				return ErrorRetryRecoverable, mongoErrorInfo
			}
			return ErrorOther, mongoErrorInfo
		case 36: // RemoteChangeDetected
			// Amazon DocumentDB reuses this code for "Connection closed" on change streams, recovers on retry
			if mongoCmdErr.HasErrorMessage(MongoConnectionClosed) {
				return ErrorRetryRecoverable, mongoErrorInfo
			}
			return ErrorOther, mongoErrorInfo
		case 40: // ConflictingUpdateOperators
			return ErrorRetryRecoverable, mongoErrorInfo
		case 43: // CursorNotFound
			return ErrorRetryRecoverable, mongoErrorInfo
		case 50: // MaxTimeMSExpired
			if mongoCmdErr.HasErrorMessage(MongoWaitingForSnapshot) {
				return ErrorRetryRecoverable, mongoErrorInfo
			}
			return ErrorOther, mongoErrorInfo
		case 91: // ShutdownInProgress
			return ErrorIgnoreConnTemporary, mongoErrorInfo
		case 202: // NetworkInterfaceExceededTimeLimit
			return ErrorNotifyConnectivity, mongoErrorInfo
		case 407: // PooledConnectionAcquisitionExceededTimeLimit
			return ErrorRetryRecoverable, mongoErrorInfo
		case 211: // KeyNotFound
			return ErrorRetryRecoverable, mongoErrorInfo
		case 234: // RetryChangeStream
			return ErrorRetryRecoverable, mongoErrorInfo
		case 136, // CappedPositionLost
			286: // ChangeStreamHistoryLost
			return ErrorNotifyChangeStreamHistoryLost, mongoErrorInfo
		case 11600, //  InterruptedAtShutdown
			11601, // Interrupted
			11602: // InterruptedDueToReplStateChange
			return ErrorRetryRecoverable, mongoErrorInfo
		case 13436: // NotPrimaryOrSecondary
			return ErrorNotifyConnectivity, mongoErrorInfo
		case 133: // FailedToSatisfyReadPreference
			return ErrorNotifyConnectivity, mongoErrorInfo
		case 17287: // Bad query specified (documentDB only)
			return ErrorRetryRecoverable, mongoErrorInfo
		default:
			return ErrorOther, mongoErrorInfo
		}
	}

	if _, ok := errors.AsType[mongo.MarshalError](err); ok {
		return ErrorOther, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "MARSHAL_ERROR",
		}
	}

	if _, ok := errors.AsType[mongo.MongocryptError](err); ok {
		return ErrorOther, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "MONGOCRYPT_ERROR",
		}
	}

	if _, ok := errors.AsType[topology.ServerSelectionError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "SERVER_SELECTION_ERROR",
		}
	}

	if _, ok := errors.AsType[topology.ConnectionError](err); ok {
		if strings.Contains(err.Error(), MongoIncompleteReadOfMessageHeader) {
			return ErrorRetryRecoverable, ErrorInfo{
				Source: ErrorSourceMongoDB,
				Code:   "CONNECTION_ERROR",
			}
		}
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "CONNECTION_ERROR",
		}
	}

	if _, ok := errors.AsType[topology.WaitQueueTimeoutError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "WAIT_QUEUE_TIMEOUT_ERROR",
		}
	}

	// ErrClientDisconnected is only produced when the topology is explicitly closed via
	// Client.Disconnect(); classify as internal to flag client lifecycle bugs in our code.
	if errors.Is(err, mongo.ErrClientDisconnected) {
		return ErrorInternal, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "CLIENT_DISCONNECTED",
		}
	}

	// MongoDB can leak error without properly encapsulate it into a pre-defined error type.
	// Use string matching as a catch-all for poolClearedErrors. These errors occur when a
	// connection pool is cleared due to another operation failure; they are always retryable
	if MongoPoolClearedErrorRe.MatchString(err.Error()) {
		mongoErrorInfo := ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "POOL_CLEARED_ERROR",
		}
		if strings.Contains(err.Error(), MongoShutdownInProgress) {
			mongoErrorInfo.Code += fmt.Sprintf("(%d)", 91)
			return ErrorIgnoreConnTemporary, mongoErrorInfo
		}
		if strings.Contains(err.Error(), MongoInterruptedDueToReplStateChange) {
			mongoErrorInfo.Code += fmt.Sprintf("(%d)", 11602)
			return ErrorRetryRecoverable, mongoErrorInfo
		}
		if strings.Contains(err.Error(), MongoIncompleteReadOfMessageHeader) {
			mongoErrorInfo.Code += "(CONNECTION_ERROR)"
			return ErrorRetryRecoverable, mongoErrorInfo
		}
		return ErrorRetryRecoverable, mongoErrorInfo
	}

	if watermarkErr, ok := errors.AsType[*exceptions.BigQueryWatermarkColumnMissingError](err); ok {
		return ErrorUnsupportedSchemaChange, ErrorInfo{
			Source: ErrorSourceBigQuery,
			Code:   "MISSING_WATERMARK_COLUMN",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable:  watermarkErr.TableName,
				ErrorAttributeKeyColumn: watermarkErr.ColumnName,
			},
		}
	}

	if _, ok := errors.AsType[*exceptions.BigQueryError](err); ok {
		bqErrorInfo := unknownErrorInfo(ErrorSourceBigQuery)
		if apiErr, ok := errors.AsType[*googleapi.Error](err); ok {
			if apiErr.Code == 400 && strings.Contains(apiErr.Message, bigQueryChangeHistoryBeforeTimeTravel) {
				bqErrorInfo.Code = "CHANGE_HISTORY_BEFORE_TIME_TRAVEL"
				return ErrorNotifyBigQueryTimeTravelExceeded, bqErrorInfo
			}
			bqErrorInfo.Code = strconv.Itoa(apiErr.Code)
			switch apiErr.Code {
			case 401, // Unauthorized
				403, // Forbidden
				404: // Not Found (e.g. missing dataset/table/staging bucket)
				return ErrorNotifyConnectivity, bqErrorInfo
			case 500, 502, 503, 504: // service-side failures, documented as safe to retry with backoff
				return ErrorRetryRecoverable, bqErrorInfo
			}
			for _, item := range apiErr.Errors {
				if _, ok := bigQueryTransientReasons[item.Reason]; ok {
					bqErrorInfo.Code += "(" + item.Reason + ")"
					return ErrorRetryRecoverable, bqErrorInfo
				}
			}
		} else if bqErr, ok := errors.AsType[*bigquery.Error](err); ok && bqErr.Reason != "" {
			bqErrorInfo.Code = bqErr.Reason
			if _, ok := bigQueryTransientReasons[bqErr.Reason]; ok {
				return ErrorRetryRecoverable, bqErrorInfo
			}
		} else if authErr, ok := errors.AsType[*auth.Error](err); ok && authErr.Response != nil {
			// token refresh failure, before the API call
			statusCode := authErr.Response.StatusCode
			bqErrorInfo.Code = "AUTH_" + strconv.Itoa(statusCode)
			switch {
			case statusCode == 401 || statusCode == 403:
				return ErrorNotifyConnectivity, bqErrorInfo
			case statusCode >= 500:
				return ErrorRetryRecoverable, bqErrorInfo
			}
		}
		return ErrorOther, bqErrorInfo
	}

	if _, ok := errors.AsType[*exceptions.GCSError](err); ok {
		gcsErrorInfo := unknownErrorInfo(ErrorSourceGCS)
		// https://docs.cloud.google.com/storage/docs/retry-strategy#retryable
		gcsStatusErrorClass := func(statusCode int) ErrorClass {
			if statusCode == 408 || statusCode == 429 || statusCode >= 500 {
				return ErrorRetryRecoverable
			}
			return ErrorOther
		}
		if apiErr, ok := errors.AsType[*googleapi.Error](err); ok {
			gcsErrorInfo.Code = strconv.Itoa(apiErr.Code)
			if apiErr.Code == 400 && strings.Contains(apiErr.Body, `"invalid_grant"`) &&
				strings.Contains(apiErr.Body, gcpUberMintError) {
				return ErrorRetryRecoverable, gcsErrorInfo
			}
			return gcsStatusErrorClass(apiErr.Code), gcsErrorInfo
		}
		if authErr, ok := errors.AsType[*auth.Error](err); ok && authErr.Response != nil {
			// token refresh failure, before the API call
			statusCode := authErr.Response.StatusCode
			gcsErrorInfo.Code = "AUTH_" + strconv.Itoa(statusCode)
			return gcsStatusErrorClass(statusCode), gcsErrorInfo
		}
		// A lost transport connection never reaches the API layer, so it carries no googleapi.Error
		// and is retried by dialing a new connection.
		if strings.Contains(err.Error(), http2ClientConnectionLost) {
			gcsErrorInfo.Code = "CONNECTION_LOST"
			return ErrorRetryRecoverable, gcsErrorInfo
		}
		return ErrorOther, gcsErrorInfo
	}

	if s3Err, ok := errors.AsType[*exceptions.S3Error](err); ok {
		s3ErrorClass := ErrorOther
		s3ErrorInfo := unknownErrorInfo(ErrorSourceS3)
		if respErr, ok := errors.AsType[*awshttp.ResponseError](s3Err); ok {
			if _, ok := retry.DefaultRetryableHTTPStatusCodes[respErr.HTTPStatusCode()]; ok {
				s3ErrorClass = ErrorRetryRecoverable
			}
			s3ErrorInfo.Code = strconv.Itoa(respErr.HTTPStatusCode())
		}
		return s3ErrorClass, s3ErrorInfo
	}

	if chException, ok := errors.AsType[*clickhouse.Exception](err); ok {
		chErrorInfo := ErrorInfo{
			Source: ErrorSourceClickHouse,
			Code:   strconv.Itoa(int(chException.Code)),
		}
		execErr, isExecErr := errors.AsType[*peerdb_clickhouse.ExecError](err)
		isViewErr := isExecErr && execErr.View()
		switch chproto.Error(chException.Code) {
		case chproto.ErrUnknownTable,
			chproto.ErrNoSuchColumnInTable,
			// "Too large string for FixedString column: (at row 10195)"
			// The only one created by us is FixedString(1) for PG QChar so assuming the user did it for a string and it didn't work
			chproto.ErrTooLargeStringSize:
			if isViewErr {
				return ErrorNotifyMVOrView, chErrorInfo
			}
			return ErrorNotifyDestinationModified, chErrorInfo
		case chproto.ErrIncorrectData:
			if isViewErr {
				return ErrorNotifyMVOrView, chErrorInfo
			}
			if isExecErr && execErr.JSONParse() {
				// When PeerDB's own query converts to JSON, a rejected source value is a PeerDB bug
				if execErr.JSONCast() {
					return ErrorOther, chErrorInfo
				}
				return ErrorNotifyDestinationModified, chErrorInfo
			}
		case chproto.ErrMemoryLimitExceeded:
			return ErrorNotifyOOM, chErrorInfo
		case chproto.ErrUnknownDatabase,
			chproto.ErrAuthenticationFailed:
			return ErrorNotifyConnectivity, chErrorInfo
		case chproto.ErrUnexpectedZookeeperError:
			if strings.Contains(chException.Message, "ZNODEEXISTS") {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrKeeperException:
			if chException.Message == "Session expired" || strings.HasPrefix(chException.Message, "Coordination error: Connection loss") {
				return ErrorRetryRecoverable, chErrorInfo
			}
			return ErrorInternalClickHouse, chErrorInfo
		case chproto.ErrNotImplemented:
			if strings.HasSuffix(chException.Message, "is not supported by storage View") {
				return ErrorNotifyDestinationModified, chErrorInfo
			}
		case chproto.ErrUnfinished:
			if strings.Contains(chException.Message, "Failed to load all data parts") {
				return ErrorNotifyClickHouseError, chErrorInfo
			}
			return ErrorRetryRecoverable, chErrorInfo
		case chproto.ErrCannotAssignAlter:
			return ErrorNotifyClickHouseError, chErrorInfo
		case chproto.ErrDeadlockAvoided:
			if ClickHouseLockingAttemptForAlterRe.MatchString(chException.Message) {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrAborted:
			// The destination server aborts in-flight queries while it restarts after a fatal error.
			if strings.Contains(chException.Message, "The server is shutting down due to a fatal error") {
				return ErrorNotifyClickHouseError, chErrorInfo
			}
			return ErrorInternalClickHouse, chErrorInfo
		case chproto.ErrTooManySimultaneousQueries:
			return ErrorIgnoreConnTemporary, chErrorInfo
		case chproto.ErrCannotParseUUID, chproto.ErrValueIsOutOfRangeOfDataType: // https://github.com/ClickHouse/ClickHouse/pull/78540
			if ClickHouseDecimalParsingRe.MatchString(chException.Message) {
				return ErrorUnsupportedDatatype, chErrorInfo
			}
			//nolint:lll
			// PeerDB maps dates to Date32, so a Date column that rejects a value outside 1970-2149 was set by the user:
			// https://github.com/ClickHouse/ClickHouse/blob/abbc002369b8bf2b54abbf54dd02a662a685c4db/src/Processors/Formats/Impl/AvroRowInputFormat.cpp#L380-L389
			if strings.Contains(chException.Message, "exceeds the range of type Date, ") {
				return ErrorNotifyDestinationModified, chErrorInfo
			}
		case chproto.ErrBadArguments:
			if ClickHouseDecimalInsertRe.MatchString(chException.Message) {
				return ErrorUnsupportedDatatype, chErrorInfo
			}
		case chproto.ErrAccessEntityNotFound:
			if ClickHouseNotFoundInUserDirsRe.MatchString(chException.Message) {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrTableAlreadyExists:
			// We are already running query CREATE TABLE IF NOT EXISTS so this is likely a replica synchronization issue
			if strings.HasSuffix(chException.Message, "is either DETACHED PERMANENTLY or was just created by another replica") {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrAccessDenied:
			return ErrorNotifyClickHousePermissionsError, chErrorInfo
		case chproto.ErrUnsupportedMethod,
			chproto.ErrIllegalColumn,
			chproto.ErrDuplicateColumn,
			chproto.ErrNotFoundColumnInBlock,
			chproto.ErrUnknownIdentifier,
			chproto.ErrUnknownFunction,
			chproto.ErrBadTypeOfField,
			chproto.ErrTooDeepRecursion,
			chproto.ErrTypeMismatch,
			chproto.ErrCannotConvertType,
			chproto.ErrIncompatibleColumns,
			chproto.ErrUnexpectedExpression,
			chproto.ErrIllegalAggregation,
			chproto.ErrNotAnAggregate,
			chproto.ErrSizesOfArraysDoesntMatch,
			chproto.ErrAliasRequired,
			chproto.ErrUnknownElementOfEnum,
			chproto.ErrNoCommonType,
			chproto.ErrIllegalTypeOfArgument:
			// during table creation these come from user-provided pieces of the table
			// definition, e.g. PARTITION BY toYYYYMM(col) referencing a nonexistent column
			if tableCreationErr, ok := errors.AsType[*exceptions.ClickHouseNormalizedTableCreationError](err); ok {
				return ErrorNotifyInvalidDestinationTableDefinition, ErrorInfo{
					Source: chErrorInfo.Source,
					Code:   chErrorInfo.Code,
					AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
						ErrorAttributeKeyTable: tableCreationErr.DestinationTable,
					},
				}
			}
			if _, ok := errors.AsType[*exceptions.ClickHouseQRepSyncError](err); ok {
				// could cause false positives, but should be rare
				return ErrorNotifyMVOrView, chErrorInfo
			}
		case chproto.ErrNotALeader:
			if strings.HasPrefix(chException.Message, "Cannot enqueue query on this replica, because it has replication lag") {
				return ErrorNotifyConnectivity, chErrorInfo
			}
		case chproto.ErrCannotScheduleTask,
			chproto.ErrQueryWasCancelled,
			chproto.ErrPocoException,
			chproto.ErrCannotReadFromSocket,
			chproto.ErrSocketTimeout,
			chproto.ErrTableIsReadOnly:
			return ErrorRetryRecoverable, chErrorInfo
		case chproto.ErrStdException:
			if ClickHouseObjectStorageIOErrorRe.MatchString(chException.Message) {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrTimeoutExceeded:
			if strings.HasSuffix(chException.Message, "distributed_ddl_task_timeout") {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrQueryIsProhibited:
			if strings.Contains(chException.Message, "Replicated DDL queries are disabled") {
				return ErrorRetryRecoverable, chErrorInfo
			}
		case chproto.ErrSupportIsDisabled:
			return ErrorNotifyClickHouseSupportIsDisabledError, chErrorInfo
		case chproto.ErrTooManyParts:
			var additionalAttributes map[AdditionalErrorAttributeKey]string
			if matches := ClickHouseTooManyPartsTableRe.FindStringSubmatch(chException.Message); len(matches) > 1 {
				additionalAttributes = map[AdditionalErrorAttributeKey]string{
					ErrorAttributeKeyTable: matches[1],
				}
			}
			return ErrorNotifyTooManyPartsError, ErrorInfo{
				Source:               chErrorInfo.Source,
				Code:                 chErrorInfo.Code,
				AdditionalAttributes: additionalAttributes,
			}
		case chproto.ErrTooManyTables:
			return ErrorNotifyClickHouseError, chErrorInfo
		case chproto.ErrUnknownUser:
			return ErrorNotifyClickHouseError, chErrorInfo
		}
		// a catch-all for MV or view errors
		if isViewErr {
			return ErrorNotifyMVOrView, chErrorInfo
		}
		// a catch-all for normalization errors, which typically indicate a bad MV or view
		if _, ok := errors.AsType[*exceptions.NormalizationError](err); ok {
			logger := internal.LoggerFromCtx(ctx)
			logger.Warn("Assuming a normalization error is bad MV or view", slog.Any("error", err))
			return ErrorNotifyMVOrView, chErrorInfo
		}
		return ErrorOther, chErrorInfo
	}

	if _, ok := errors.AsType[*peerdb_clickhouse.InvalidFragmentError](err); ok {
		errInfo := unknownErrorInfo(ErrorSourceOther)
		if tableCreationErr, ok := errors.AsType[*exceptions.ClickHouseNormalizedTableCreationError](err); ok {
			errInfo.AdditionalAttributes = map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable: tableCreationErr.DestinationTable,
			}
		}
		return ErrorNotifyInvalidDestinationTableDefinition, errInfo
	}

	if numericOutOfRangeError, ok := errors.AsType[*exceptions.NumericOutOfRangeError](err); ok {
		return ErrorLossyConversion, ErrorInfo{
			Source: "typeConversion",
			Code:   "NUMERIC_OUT_OF_RANGE",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable:  numericOutOfRangeError.DestinationTable,
				ErrorAttributeKeyColumn: numericOutOfRangeError.DestinationColumn,
			},
		}
	}

	if numericTruncatedError, ok := errors.AsType[*exceptions.NumericTruncatedError](err); ok {
		return ErrorLossyConversion, ErrorInfo{
			Source: "typeConversion",
			Code:   "NUMERIC_TRUNCATED",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable:  numericTruncatedError.DestinationTable,
				ErrorAttributeKeyColumn: numericTruncatedError.DestinationColumn,
			},
		}
	}

	if incompatibleColumnTypeError, ok := errors.AsType[*exceptions.MySQLIncompatibleColumnTypeError](err); ok {
		return ErrorUnsupportedSchemaChange, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_SCHEMA_CHANGE",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable:  incompatibleColumnTypeError.TableName,
				ErrorAttributeKeyColumn: incompatibleColumnTypeError.ColumnName,
			},
		}
	}

	if _, ok := errors.AsType[*exceptions.MySQLUnsupportedBinlogRowMetadataError](err); ok {
		return ErrorNotifyBinlogRowMetadataInvalid, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_BINLOG_ROW_METADATA",
		}
	}

	if partialJsonUnsupportedError, ok := errors.AsType[*exceptions.MySQLUnsupportedBinlogRowValueOptionsError](err); ok {
		return ErrorNotifyBinlogPartialJsonUnsupported, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_PARTIAL_JSON",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable: fmt.Sprintf("%s.%s", partialJsonUnsupportedError.Schema, partialJsonUnsupportedError.Table),
			},
		}
	}

	if compressedColumnError, ok := errors.AsType[*exceptions.MySQLUnsupportedCompressedColumnError](err); ok {
		return ErrorNotifyMySQLCompressedColumnUnsupported, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_COMPRESSED_COLUMN",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable: fmt.Sprintf("%s.%s", compressedColumnError.SchemaName, compressedColumnError.TableName),
			},
		}
	}

	if unsupportedDDLError, ok := errors.AsType[*exceptions.MySQLUnsupportedDDLError](err); ok {
		return ErrorNotifyBinlogRowMetadataInvalid, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_SCHEMA_CHANGE",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable: unsupportedDDLError.TableName,
			},
		}
	}

	if strings.Contains(err.Error(), replication.ErrChecksumMismatch.Error()) {
		return ErrorNotifyBinlogInvalid, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "BINLOG_CHECKSUM_MISMATCH",
		}
	}

	// The source sends a heartbeat whenever the binlog has no unsent events, so silence across several
	// heartbeat periods means the connection to the source is broken rather than merely idle, and the
	// documented remedy is to reconnect: https://dev.mysql.com/worklog/task/?id=342
	// Only the customer can act on the source server or on the network path in between.
	if _, ok := errors.AsType[*exceptions.MySQLStaleConnectionError](err); ok {
		return ErrorNotifyConnectivity, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "CONNECTION_STALE",
		}
	}

	if _, ok := errors.AsType[*exceptions.MySQLBinlogIncidentError](err); ok {
		return ErrorNotifyBinlogInvalid, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "BINLOG_INCIDENT",
		}
	}

	if partialRowEventError, ok := errors.AsType[*exceptions.MySQLUnsupportedPartialRowEventError](err); ok {
		return ErrorNotifyBinlogPartialRowEventUnsupported, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_PARTIAL_ROW_EVENT",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable: fmt.Sprintf("%s.%s", partialRowEventError.Schema, partialRowEventError.Table),
			},
		}
	}

	if mysqlGeometryParseError, ok := errors.AsType[*exceptions.MySQLGeometryParseError](err); ok &&
		strings.Contains(mysqlGeometryParseError.Error(), mysqlGeometryLinearRingNotClosedError) {
		return ErrorUnsupportedDatatype, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "UNSUPPORTED_GEOMETRY_LINEAR_RING_NOT_CLOSED",
		}
	}

	// mysql execute error is a generic error that can happen when interacting with mysql server;
	// intentionally checked this after other more specific mysql errors above
	if mysqlExecuteError, ok := errors.AsType[*exceptions.MySQLExecuteError](err); ok {
		errClass := ErrorOther
		if mysqlExecuteError.Retryable {
			errClass = ErrorRetryRecoverable
		}
		if strings.Contains(mysqlExecuteError.Error(), mysqlServerTLSNotSupported) {
			errClass = ErrorNotifyConnectivity
		}
		return errClass, ErrorInfo{
			Source: ErrorSourceMySQL,
			Code:   "EXECUTE_ERROR",
		}
	}

	if postgresPrimaryKeyModifiedError, ok := errors.AsType[*exceptions.PrimaryKeyModifiedError](err); ok {
		return ErrorUnsupportedSchemaChange, ErrorInfo{
			Source: pgErrSource,
			Code:   "UNSUPPORTED_SCHEMA_CHANGE",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable:  postgresPrimaryKeyModifiedError.TableName,
				ErrorAttributeKeyColumn: postgresPrimaryKeyModifiedError.ColumnName,
			},
		}
	}

	if postgresReplicaIdentityIndexError, ok := errors.AsType[*exceptions.ReplicaIdentityIndexError](err); ok {
		return ErrorUnsupportedSchemaChange, ErrorInfo{
			Source: pgErrSource,
			Code:   "UNSUPPORTED_SCHEMA_CHANGE",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable:  postgresReplicaIdentityIndexError.Table,
				ErrorAttributeKeyColumn: "n/a",
			},
		}
	}

	if mongoInvalidIdValueError, ok := errors.AsType[*exceptions.MongoInvalidIdValueError](err); ok {
		return ErrorNotifyInvalidSortKey, ErrorInfo{
			Source: ErrorSourceMongoDB,
			Code:   "INVALID_SORT_KEY",
			AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
				ErrorAttributeKeyTable: mongoInvalidIdValueError.Table,
			},
		}
	}

	// pg_dump automated schema migration pipes into psql, so a missing destination extension surfaces
	// as plain stderr text rather than a *pgconn.PgError.
	if PostgresExtensionNotAvailableRe.MatchString(err.Error()) {
		return ErrorNotifyPostgresExtensionNotAvailable, ErrorInfo{
			Source: ErrorSourcePostgres,
			Code:   "EXTENSION_NOT_AVAILABLE",
		}
	}

	if strings.Contains(err.Error(), "pg_dump schema migration failed") &&
		PostgresSchemaMigrationObjectExistsRe.MatchString(err.Error()) {
		return ErrorNotifyPostgresSchemaMigrationObjectExists, ErrorInfo{
			Source: ErrorSourcePostgres,
			Code:   "OBJECT_ALREADY_EXISTS",
		}
	}

	return ErrorOther, unknownErrorInfo(ErrorSourceOther)
}
