package alerting

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/storage"
	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	pErrors "github.com/pingcap/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/api/googleapi"

	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

func TestPostgresDNSErrorShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	config, err := pgx.ParseConfig("postgres://non-existent.domain.invalid:123/db")
	require.NoError(t, err)
	_, err = pgx.ConnectConfig(t.Context(), config)
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceNet,
		Code:   "net.DNSError",
	}, errInfo, "Unexpected error info")
}

func TestCockroachDBWrappedPgErrorShouldKeepCockroachDBSource(t *testing.T) {
	t.Parallel()

	// the CockroachDB connector tags every connection error so that Postgres
	// SQLSTATE classification applies but the source stays cockroachdb
	err := fmt.Errorf("failed to create changefeed: %w",
		exceptions.NewCockroachDBError(&pgconn.PgError{
			Code:    pgerrcode.UndefinedTable,
			Message: `relation "public.events" does not exist`,
		}))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceCockroachDB,
		Code:   pgerrcode.UndefinedTable,
	}, errInfo, "Unexpected error info")
}

func TestCockroachDBInvalidSnapshotApplicationErrorShouldKeepCockroachDBSource(t *testing.T) {
	t.Parallel()

	// the CockroachDB connector raises the invalid snapshot application error
	// over a wrapped CockroachDB read error, so the classification keeps
	// pointing at cockroachdb rather than postgres
	err := temporal.NewNonRetryableApplicationError(
		"snapshot timestamp is older than the replica GC threshold, resync the mirror",
		exceptions.ApplicationErrorTypeIrrecoverableInvalidSnapshot.String(),
		fmt.Errorf("failed to query for min/max: %w", exceptions.NewCockroachDBError(&pgconn.PgError{
			Code:    pgerrcode.InternalError,
			Message: "batch timestamp must be after replica GC threshold",
		})))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyInvalidSnapshotIdentifier, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceCockroachDB,
		Code:   exceptions.ApplicationErrorTypeIrrecoverableInvalidSnapshot.String(),
	}, errInfo, "Unexpected error info")
}

func TestCockroachChangefeedIrrecoverableErrorShouldNotifyUser(t *testing.T) {
	t.Parallel()

	// changefeed failures no retry can fix (cursor past the GC threshold,
	// watched table truncated, dropped or unresolvable at the cursor) notify
	// the user that only a resync helps, mirroring the MySQL binlog-invalid
	// handling
	for _, code := range []string{"CURSOR_PAST_GC", "TABLE_TRUNCATED", "TABLE_DROPPED", "TABLE_NOT_AT_CURSOR"} {
		err := fmt.Errorf("PullRecords failed: %w",
			exceptions.NewCockroachChangefeedIrrecoverableError(code,
				fmt.Errorf("changefeed cannot resume: %w", exceptions.NewCockroachDBError(&pgconn.PgError{
					Code:    pgerrcode.InternalError,
					Message: "batch timestamp must be after replica GC threshold",
				}))))
		errorClass, errInfo := GetErrorClass(t.Context(), err)
		assert.Equal(t, ErrorNotifyChangefeedInvalid, errorClass, "Unexpected error class for %s", code)
		assert.Equal(t, NotifyUser, errorClass.ErrorAction(), "Unexpected error action for %s", code)
		assert.Equal(t, ErrorInfo{
			Source: ErrorSourceCockroachDB,
			Code:   code,
		}, errInfo, "Unexpected error info for %s", code)
	}
}

func TestUnwrappedPgErrorShouldKeepPostgresSource(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("query failed: %w", &pgconn.PgError{
		Code:    pgerrcode.UndefinedTable,
		Message: `relation "public.events" does not exist`,
	})
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UndefinedTable,
	}, errInfo, "Unexpected error info")
}

func TestDDLReplicationErrorWrappingPgErrorShouldKeepDDLCode(t *testing.T) {
	t.Parallel()

	pgErr := &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege, Message: "must be owner of table events"}
	err := fmt.Errorf("normalize: %w",
		exceptions.NewDDLReplicationError("public.events", `failed to apply "ALTER TABLE"`, pgErr, true))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	require.Equal(t, ErrorNotifyDDLReplication, errorClass)
	require.Equal(t, ErrorInfo{Source: ErrorSourcePostgres, Code: "DDL_REPLICATION_BLOCKED"}, errInfo)

	err = exceptions.NewDDLReplicationError("public.events", "table rewritten", pgErr, false)
	errorClass, errInfo = GetErrorClass(t.Context(), err)
	require.Equal(t, ErrorNotifyDDLReplication, errorClass)
	require.Equal(t, ErrorInfo{Source: ErrorSourcePostgres, Code: "DDL_REPLICATION_NOTICE"}, errInfo)

	err = exceptions.NewDDLReplicationError("", "cannot read the DDL message at LSN 0/10", pgconn.ErrConnClosed, true)
	errorClass, errInfo = GetErrorClass(t.Context(), err)
	require.Equal(t, ErrorNotifyConnectivity, errorClass)
	require.Equal(t, ErrorInfo{Source: ErrorSourceNet, Code: "CONN_CLOSED"}, errInfo)
}

func TestQRepMissingWatermarkTableShouldBeSourceTableMissing(t *testing.T) {
	t.Parallel()

	// Mirrors the QRep partition-planning chain: classifyTable finds no pg_class row for the
	// watermark table, and the connector and activity wrappers each add context on the way out.
	err := shared.WrapError("failed to get partitions from source",
		fmt.Errorf("failed to get partitions: %w",
			fmt.Errorf(`table "public"."whois_scans" not found in pg_class: %w`, shared.ErrTableDoesNotExist)))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifySourceTableMissing, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   "TABLE_DOES_NOT_EXIST",
	}, errInfo, "Unexpected error info")
}

func TestOtherDNSErrorsShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	hostName := "non-existent.domain.invalid"
	_, err := net.Dial("tcp", hostName+":123")
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorSourceNet, errInfo.Source, "Unexpected error source")
	assert.Regexp(t, "^lookup "+hostName+"( on [\\w\\d\\.:]*)?: no such host$", errInfo.Code, "Unexpected error code")
}

func TestSSHTunnelConnectionErrorShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	// Mirrors how the Postgres CDC loop wraps a read failure once the SSH tunnel has gone bad.
	err := fmt.Errorf("error in PullRecords: %w",
		exceptions.NewSSHTunnelConnectionError(fmt.Errorf("ReceiveMessage failed: %w", net.ErrClosed)))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceSSH,
		Code:   "TUNNEL_CONNECTION_LOST",
	}, errInfo, "Unexpected error info")
}

func TestSSHTunnelRecoverableDialError(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("failed to sync records: %w",
		fmt.Errorf("failed to get schema for watermark table xxx.xxx: %w",
			exceptions.NewMySQLExecuteError(exceptions.NewSSHTunnelDialError(
				errors.New("ssh: unexpected packet in response to channel open: <nil>"),
			))))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceSSH,
		Code:   "TUNNEL_DIAL_ERROR",
	}, errInfo)
}

func TestSSHTunnelDialConnectFailedShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	// The SSH bastion rejected the forwarded connection to the source (DNS / refused / timeout).
	err := fmt.Errorf("failed to create connection: %w",
		exceptions.NewSSHTunnelDialError(errors.New("ssh: rejected: connect failed (Name or service not known)")))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceSSH,
		Code:   "TUNNEL_DIAL_ERROR",
	}, errInfo)
}

func TestSSHTunnelDialClosedConnShouldBeRetryable(t *testing.T) {
	t.Parallel()

	// We force-closed our own tunnel (syncer.Close hung / keepalive failure), then dialed on the dead client.
	err := fmt.Errorf("connection to source down: %w",
		exceptions.NewSSHTunnelDialError(&net.OpError{Op: "dial", Err: net.ErrClosed}))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceSSH,
		Code:   "TUNNEL_DIAL_ERROR",
	}, errInfo)
}

func TestSSHTunnelClosedPipeErrorShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	// Mirrors how deadlineCapableConn wraps net.Pipe teardown errors when an
	// SSH-tunneled connection is torn down while a query is in flight.
	err := fmt.Errorf("receive message failed: %w", exceptions.NewSSHTunnelClosedError(io.ErrClosedPipe))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceSSH,
		Code:   "TUNNEL_CONNECTION_CLOSED",
	}, errInfo)
}

func TestNeonConnectivityErrorShouldBeConnectivity(t *testing.T) {
	t.Skip("Not a good idea to run this test in CI as it goes to Neon, maybe we need a better mock")
	config, err := pgx.ParseConfig("postgres://random-endpoint-id-here.us-east-2.aws.neon.tech:5432/db?options=endpoint%3Dtest_endpoint")
	require.NoError(t, err)
	_, err = pgx.ConnectConfig(t.Context(), config)
	t.Logf("Error: %v", err)
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   "UNKNOWN",
	}, errInfo, "Unexpected error info")
}

func TestClickHouseAvroDecimalErrorShouldBeUnsupportedDatatype(t *testing.T) {
	// Simulate an Avro decimal error
	errCodes := []int{int(chproto.ErrCannotParseUUID), int(chproto.ErrValueIsOutOfRangeOfDataType)}
	for _, code := range errCodes {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			exception := clickhouse.Exception{
				Code: int32(code),
				// can't split across lines as regex will not match
				//nolint:lll
				Message: `Cannot parse type Decimal(76, 38), expected non-empty binary data with size equal to or less than 32, got 57: (at row 72423)....`,
			}
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to sync records: %w", &exception))
			assert.Equal(t, ErrorUnsupportedDatatype, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceClickHouse,
				Code:   strconv.Itoa(code),
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestClickHouseAvroDateOutOfRangeShouldBeDestinationModified(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrValueIsOutOfRangeOfDataType),
		//nolint:lll
		Message: `Input value -1224 exceeds the range of type Date, which is [0, 65535]: (in file/uri clickpipes-svc-3bd17e20-1032-4251-bcf3-6d49358a5e4f/clone_mirror_f8d0710c__40e5__4879__b39e__3d93f745477f_public_boughed_46e3147e_4925_4580_b822_b908137eb985/clone_mirror_f8d0710c__40e5__4879__b39e__3d93f745477f_public_boughed_46e3147e_4925_4580_b822_b908137eb985/37800a62-d8c4-4c11-97e4-d7aa76ff8cc3.000000.avro): While executing AvroRowInputFormat: While executing ReadFromObjectStorage`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to sync records: %w",
		exceptions.NewClickHouseQRepSyncError(
			peerdb_clickhouse.NewExecError(err, peerdb_clickhouse.ExecTraits{}), "boughed", "default")))
	assert.Equal(t, ErrorNotifyDestinationModified, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrValueIsOutOfRangeOfDataType)),
	}, errInfo, "Unexpected error info")
}

func TestClickHouseAvroDate32OutOfRangeShouldBeOther(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    int32(chproto.ErrValueIsOutOfRangeOfDataType),
		Message: `Input value -44641 exceeds the range of type Date32, which is [-25567, 120529]: While executing AvroRowInputFormat`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to sync records: %w",
		exceptions.NewClickHouseQRepSyncError(
			peerdb_clickhouse.NewExecError(err, peerdb_clickhouse.ExecTraits{}), "boughed", "default")))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrValueIsOutOfRangeOfDataType)),
	}, errInfo, "Unexpected error info")
}

func TestClickHouseSelectFromDestinationDuringQrepAsMvError(t *testing.T) {
	// Simulate an Avro decimal error
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrIllegalTypeOfArgument),
		Message: `Nested type Array(String) cannot be inside Nullable type: In scope SELECT
				col1, col2, col3 AS some_other_col, _peerdb_synced_at, _peerdb_is_deleted, _peerdb_version
				FROM    db_name_xyz.error_table_name_abc AS inp ARRAY JOIN JSONExtractArrayRaw(some_json_data) AS s ARRAY JOIN
				JSONExtractArrayRaw(JSONExtractRaw(s, 'more_data')) AS md SETTINGS final = 1`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to sync records: %w",
		exceptions.NewClickHouseQRepSyncError(err, "error_table_name_abc", "db_name_xyz")))
	assert.Equal(t, ErrorNotifyMVOrView, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrIllegalTypeOfArgument)),
	}, errInfo, "Unexpected error info")
}

func TestPostgresWalRemovedErrorShouldBeNotifyUser(t *testing.T) {
	for _, code := range []string{pgerrcode.InternalError, pgerrcode.UndefinedFile} {
		t.Run(code, func(t *testing.T) {
			// Simulate a WAL removed error
			err := &exceptions.PostgresWalError{
				Msg: &pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     code,
					Message:  "requested WAL segment 000000010001337F0000002E has already been removed",
				},
			}
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
			assert.Equal(t, ErrorNotifyWalSegmentRemoved, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   code,
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestAuroraInternalWALErrorShouldBeRecoverable(t *testing.T) {
	// Simulate Aurora Internal WAL error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  "Internal error encountered during logical decoding: 131",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresWalRaiseErrorShouldBeRecoverable(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.DataCorrupted,
		Message:  "could not read from log segment 0000000100000EA000000039, offset 35536896: read 0 of 8192",
		Routine:  "WALReadRaiseError",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("error starting replication at startLsn - 16084218300273: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.DataCorrupted,
	}, errInfo)
}

func TestNeonProjectQuotaExceededErrorShouldBeConnectivity(t *testing.T) {
	// Simulate a Neon project quota exceeded error
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.InternalError,
		Message:  "Your account or project has exceeded the compute time quota. Upgrade your plan to increase limits.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewPeerCreateError(fmt.Errorf("failed to create connection: failed to connect to `<user, host>: server error: `: %w", err)))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestNeonDonorWalLaggingErrorShouldBeRecoverable(t *testing.T) {
	// Simulate Neon's walsender failing to read WAL because the donor safekeeper is lagging behind
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message: "[walsender] Failed to read WAL (req_lsn=0/DD7D4000, len=8192): closing remote connection: " +
				"requested WAL up to 0/DD7D6000, but current donor xxx.aws.neon.tech:6401 has only up to 0/DD7D5FF8",
			File:    "walsender_hooks.c",
			Line:    144,
			Routine: "NeonWALPageRead",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo)
}

func TestPostgresMemoryAllocErrorShouldBeSlotMemalloc(t *testing.T) {
	// Simulate a Postgres memory allocation error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  "invalid memory alloc request size 1073741824",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorNotifyPostgresSlotMemalloc, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresPfreeInvalidPointerErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a Postgres pfree invalid pointer error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  "pfree called with invalid pointer 0x400720764ed0 (header 0x0000400720825ae0) ",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresCouldNotRenameSnapshotErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a transient logical decoding snapshot temp file rename failure
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  `could not rename file "pg_logical/snapshots/25-3370F40.snap.19943.tmp" to "pg_logical/snapshots/25-3370F40.snap": `,
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresCouldNotOpenSnapshotErrorShouldBeRecoverable(t *testing.T) {
	for _, code := range []string{pgerrcode.UndefinedFile, pgerrcode.InternalError} {
		t.Run(code, func(t *testing.T) {
			// Simulate a transient logical decoding snapshot temp file creation failure
			err := &exceptions.PostgresWalError{
				Msg: &pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     code,
					Message:  `could not open file "pg_logical/snapshots/2-8B023150.snap.8007.tmp": No such file or directory`,
					File:     "snapbuild.c",
					Line:     1821,
					Routine:  "SnapBuildSerialize",
				},
			}
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed in pull records when: %w", err))
			assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   code,
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestPostgresCouldNotRenameSnapshotErrorUnderUndefinedFileShouldBeRecoverable(t *testing.T) {
	// The rename variant of the same failure, reported as a file access error instead of an internal error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.UndefinedFile,
			Message:  `could not rename file "pg_logical/snapshots/25-3370F40.snap.19943.tmp" to "pg_logical/snapshots/25-3370F40.snap": `,
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UndefinedFile,
	}, errInfo, "Unexpected error info")
}

func TestPostgresUnrecognizedSIMessageIDErrorShouldBeRecoverable(t *testing.T) {
	// Simulate shared invalidation message corruption error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "FATAL",
			Code:     pgerrcode.InternalError,
			Message:  "unrecognized SI message ID: -60",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("ReceiveMessage failed: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresCouldNotRenameSlotStateFileErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a transient replication slot state file rename failure, in both the
	// upstream wording and the "rename file from" wording of patched managed builds
	for name, message := range map[string]string{
		"upstream": `could not rename file "pg_replslot/peerflow_slot_mirror_cc397dd6__c4f0__4d10__82ad__d68bcc8c4944/state.tmp" ` +
			`to "pg_replslot/peerflow_slot_mirror_cc397dd6__c4f0__4d10__82ad__d68bcc8c4944/state": Success`,
		"patched": `could not rename file from "pg_replslot/peerflow_slot_mirror_cc397dd6__c4f0__4d10__82ad__d68bcc8c4944/state.tmp" ` +
			`to "pg_replslot/peerflow_slot_mirror_cc397dd6__c4f0__4d10__82ad__d68bcc8c4944/state": Success`,
	} {
		t.Run(name, func(t *testing.T) {
			err := &exceptions.PostgresWalError{
				Msg: &pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     pgerrcode.InternalError,
					Message:  message,
					File:     "slot.c",
					Line:     2096,
					Routine:  "SaveSlotToPath",
				},
			}
			errorClass, errInfo := GetErrorClass(t.Context(),
				fmt.Errorf("failed in pull records when: %w", fmt.Errorf("Postgres WAL error: %w", err)))
			assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   pgerrcode.InternalError,
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestClickHouseAccessEntityNotFoundErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a ClickHouse access entity not found error
	for idx, msg := range []string{
		"ID(a14c2a1c-edcd-5fcb-73be-bd04e09fccb7) not found in user directories",
		// With backticks
		"ID(a14c2a1c-edcd-5fcb-73be-bd04e09fccb7) not found in `user directories`",
	} {
		t.Run(fmt.Sprintf("Test case %d", idx), func(t *testing.T) {
			err := &clickhouse.Exception{
				Code:    492,
				Message: msg,
			}
			errorClass, errInfo := GetErrorClass(t.Context(),
				exceptions.NewClickHouseQRepSyncError(fmt.Errorf("error in WAL: %w", err), "", ""))
			assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceClickHouse,
				Code:   "492",
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestClickHouseUnexpectedZookeeperZnodeExistsErrorShouldBeRecoverable(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    int32(chproto.ErrUnexpectedZookeeperError),
		Message: "Got unexpected ZooKeeper error ZNODEEXISTS (at index 10) for part all_0_0_1",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewClickHouseQRepSyncError(fmt.Errorf("failed to sync records: QRepSync Error: %w", err), "", ""))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrUnexpectedZookeeperError)),
	}, errInfo)
}

func TestClickHouseAccessDeniedErrorShouldBeNotifyPermissions(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    int32(chproto.ErrAccessDenied),
		Message: "user@example.com: Not enough privileges. To execute this query, it's necessary to have the grant READ ON S3",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf(
			"failed to normalize records: failed to copy avro stages to destination: %w", err,
		)))
	assert.Equal(t, ErrorNotifyClickHousePermissionsError, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrAccessDenied)),
	}, errInfo, "Unexpected error info")
}

func TestClickHousePushingToViewShouldBeMvError(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrCannotConvertType),
		Message: `Conversion from AggregateFunction(argMax, DateTime64(9), DateTime64(9)) to
		AggregateFunction(argMax, Nullable(DateTime64(9)), DateTime64(9))
		is not supported: while converting source column created_at to destination column created_at:
		while pushing to view db_name.hello_mv`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf("error in WAL: %w",
			peerdb_clickhouse.NewExecError(err, peerdb_clickhouse.ExecTraits{View: true}))))
	assert.Equal(t, ErrorNotifyMVOrView, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "70",
	}, errInfo, "Unexpected error info")
}

func TestClickHouseChaoticNormalizeErrorShouldBeNotifyMVNow(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrNoCommonType),
		Message: `There is no supertype for types String, Int64 because some of them are String/FixedString/Enum and some of them are not:
				JOIN INNER JOIN ... ON table_B.column_1 = table_A.column_2 cannot infer common type in ON section for keys.
				Left key __table1.column_2 type String. Right key __table2.column_1 type Int64`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf(`Normalization Error: failed to normalize records:
		 error while inserting into normalized table table_A: %w`, err)))
	assert.Equal(t, ErrorNotifyMVOrView, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "386",
	}, errInfo, "Unexpected error info")
}

func TestClickHouseCreateNormalizedTableUnknownIdentifierShouldBeNotifyInvalidDestinationTableDefinition(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrUnknownIdentifier),
		Message: "Missing columns: 'created_at' while processing: 'toYYYYMM(created_at)', required columns: 'created_at', " +
			"available columns: 'userId' 'currency' '_peerdb_is_deleted' '_peerdb_synced_at' '_peerdb_version' 'createdAt' 'updatedAt'",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to setup normalized table bonuses: %w",
			exceptions.NewClickHouseNormalizedTableCreationError(
				fmt.Errorf("[clickhouse] error while creating destination ClickHouse table: %w", err), "bonuses")))
	assert.Equal(t, ErrorNotifyInvalidDestinationTableDefinition, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrUnknownIdentifier)),
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "bonuses",
		},
	}, errInfo, "Unexpected error info")
}

func TestPostgresPublicationDoesNotExistErrorShouldBePublicationMissing(t *testing.T) {
	// Simulate a publication does not exist error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.UndefinedObject,
			Message:  `publication "custom_pub" does not exist`,
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorNotifyPublicationMissing, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UndefinedObject,
	}, errInfo, "Unexpected error info")
}

func TestPostgresSnapshotDoesNotExistErrorShouldBeInvalidSnapshot(t *testing.T) {
	// Simulate a snapshot does not exist error
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.UndefinedObject,
		Message:  `snapshot "custom_snap" does not exist`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to set snapshot: %w", err))
	assert.Equal(t, ErrorNotifyInvalidSnapshotIdentifier, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UndefinedObject,
	}, errInfo, "Unexpected error info")
}

func TestPostgresInvalidValueForSynchronizedStandbySlots(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.InvalidParameterValue,
		Message:  `"synchronized_standby_slots"`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to query for total rows: %w", err))
	assert.Equal(t, ErrorNotifyInvalidSynchronizedStandbySlots, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InvalidParameterValue,
	}, errInfo, "Unexpected error info")
}

func TestPostgresInvalidEnumValueOnNormalize(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.InvalidTextRepresentation,
		Message:  `invalid input value for enum worker_status: "merged"`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to normalize records: error executing normalize statement for table public.workers: %w", err))
	assert.Equal(t, ErrorNotifyInvalidEnumValue, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InvalidTextRepresentation,
	}, errInfo, "Unexpected error info")
}

func TestPostgresCheckConstraintViolationOnNormalize(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.CheckViolation,
		Message:  `new row for relation "products" violates check constraint "product_kind_constraint"`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to normalize records: error executing normalize statement for table public.products: %w", err))
	assert.Equal(t, ErrorNotifyConstraintViolation, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.CheckViolation,
	}, errInfo, "Unexpected error info")
}

func TestPostgresUniqueViolationOnNormalize(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.UniqueViolation,
		Message:  `duplicate key value violates unique constraint "products_pkey"`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to normalize records: error executing normalize statement for table public.products: %w", err))
	assert.Equal(t, ErrorNotifyConstraintViolation, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UniqueViolation,
	}, errInfo, "Unexpected error info")
}

// postgresNormalizeError wraps a destination error the way the Postgres normalize path does:
// normalize_apply.go names the table, and startNormalize wraps it in a NormalizationError.
func postgresNormalizeError(table string, pgErr *pgconn.PgError) error {
	return exceptions.NewNormalizationError(fmt.Errorf("failed to normalize records: %w",
		fmt.Errorf("error executing normalize statement for table %s: %w", table, pgErr)))
}

func TestPostgresNotNullViolationOnNormalize(t *testing.T) {
	t.Parallel()

	// Postgres names the schema, table and column of a not-null violation
	err := postgresNormalizeError("public.CarePlan", &pgconn.PgError{
		Severity:   "ERROR",
		Code:       pgerrcode.NotNullViolation,
		Message:    `null value in column "clientId" of relation "CarePlan" violates not-null constraint`,
		SchemaName: "public",
		TableName:  "CarePlan",
		ColumnName: "clientId",
	})
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConstraintViolation, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.NotNullViolation,
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable:  "public.CarePlan",
			ErrorAttributeKeyColumn: "clientId",
		},
	}, errInfo, "Unexpected error info")
}

func TestPostgresForeignKeyAndExclusionViolationOnNormalize(t *testing.T) {
	t.Parallel()

	// Postgres names the schema, table and constraint of these violations, but no column
	for name, pgErr := range map[string]*pgconn.PgError{
		"foreign key": {
			Severity:       "ERROR",
			Code:           pgerrcode.ForeignKeyViolation,
			Message:        `insert or update on table "orders" violates foreign key constraint "orders_customer_id_fkey"`,
			Detail:         `Key (customer_id)=(42) is not present in table "customers".`,
			SchemaName:     "public",
			TableName:      "orders",
			ConstraintName: "orders_customer_id_fkey",
		},
		"exclusion": {
			Severity:       "ERROR",
			Code:           pgerrcode.ExclusionViolation,
			Message:        `conflicting key value violates exclusion constraint "orders_no_overlap"`,
			SchemaName:     "public",
			TableName:      "orders",
			ConstraintName: "orders_no_overlap",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			errorClass, errInfo := GetErrorClass(t.Context(), postgresNormalizeError("public.orders", pgErr))
			assert.Equal(t, ErrorNotifyConstraintViolation, errorClass, "Unexpected error class")
			assert.Equal(t, NotifyUser, errorClass.ErrorAction(), "Unexpected error action")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   pgErr.Code,
				AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
					ErrorAttributeKeyTable:      "public.orders",
					ErrorAttributeKeyConstraint: pgErr.ConstraintName,
				},
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestPostgresDestinationSchemaMismatchOnNormalize(t *testing.T) {
	t.Parallel()

	// Postgres names the missing or mistyped object only in the message, so there are no attributes
	for name, pgErr := range map[string]*pgconn.PgError{
		"undefined table": {
			Severity: "ERROR",
			Code:     pgerrcode.UndefinedTable,
			Message:  `relation "public.orders" does not exist`,
		},
		"undefined column": {
			Severity: "ERROR",
			Code:     pgerrcode.UndefinedColumn,
			Message:  `column "status" of relation "orders" does not exist`,
		},
		"undefined function": {
			Severity: "ERROR",
			Code:     pgerrcode.UndefinedFunction,
			Message:  `operator does not exist: integer = text`,
			Hint:     `No operator matches the given name and argument types. You might need to add explicit type casts.`,
		},
		"datatype mismatch": {
			Severity: "ERROR",
			Code:     pgerrcode.DatatypeMismatch,
			Message:  `column "status" is of type integer but expression is of type text`,
			Hint:     `You will need to rewrite or cast the expression.`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			errorClass, errInfo := GetErrorClass(t.Context(), postgresNormalizeError("public.orders", pgErr))
			assert.Equal(t, ErrorNotifyDestinationModified, errorClass, "Unexpected error class")
			assert.Equal(t, NotifyUser, errorClass.ErrorAction(), "Unexpected error action")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   pgErr.Code,
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestPostgresUndefinedColumnOutsideNormalizeIsNotDestinationModified(t *testing.T) {
	t.Parallel()

	// The same SQLSTATE from a source query is not about the destination, so it keeps the default class
	err := fmt.Errorf("failed to query for total rows: %w", &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.UndefinedColumn,
		Message:  `column "updated_at" does not exist`,
	})
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UndefinedColumn,
	}, errInfo, "Unexpected error info")
}

func TestPostgresExtensionNotAvailableOnSchemaDump(t *testing.T) {
	for name, message := range map[string]string{
		"not available": `psql failed: exit status 3
stderr:
psql:<stdin>:42: ERROR:  extension "vector" is not available`,
		"missing control file": `psql failed: exit status 3
stderr:
psql:<stdin>:42: ERROR:  could not open extension control file "/usr/share/postgresql/16/extension/vector.control": No such file or directory`,
	} {
		t.Run(name, func(t *testing.T) {
			err := fmt.Errorf("pg_dump schema migration failed: %s", message)
			errorClass, errInfo := GetErrorClass(t.Context(), err)
			assert.Equal(t, ErrorNotifyPostgresExtensionNotAvailable, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   "EXTENSION_NOT_AVAILABLE",
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestPostgresObjectExistsOnSchemaDump(t *testing.T) {
	for name, message := range map[string]string{
		"schema": `psql failed: exit status 3
stderr:
ERROR:  schema "__postgres_by_clickhouse_quickstart_1794225965" already exists`,
		"relation": `psql failed: exit status 3
stderr:
psql:<stdin>:42: ERROR:  relation "users" already exists`,
	} {
		t.Run(name, func(t *testing.T) {
			err := fmt.Errorf("pg_dump schema migration failed: pg_dump schema migration failed: %s", message)
			errorClass, errInfo := GetErrorClass(t.Context(), err)
			assert.Equal(t, ErrorNotifyPostgresSchemaMigrationObjectExists, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   "OBJECT_ALREADY_EXISTS",
			}, errInfo, "Unexpected error info")
		})
	}

	// outside of the pg_dump schema migration, the same text is not classified
	errorClass, _ := GetErrorClass(t.Context(), errors.New(`ERROR:  relation "users" already exists`))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
}

func TestPostgresGeneratedAlwaysColumnOnNormalize(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.GeneratedAlways,
		Message:  `cannot insert a non-DEFAULT value into column "id"`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to normalize records: error executing normalize statement for table public.products: %w", err))
	assert.Equal(t, ErrorNotifyGeneratedAlwaysColumn, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.GeneratedAlways,
	}, errInfo, "Unexpected error info")
}

func TestPostgresLogicalDecodingNotSupportedOnStandby(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.FeatureNotSupported,
		Message:  "logical decoding cannot be used while in recovery",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error starting replication at startLsn - 11763874329649: %w", err))
	assert.Equal(t, ErrorNotifyLogicalDecodingStandbyNotSupported, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.FeatureNotSupported,
	}, errInfo)
}

func TestPostgresLogicalDecodingOnStandbyRequiresWalLevel(t *testing.T) {
	for name, message := range map[string]string{
		"pg16": "logical decoding on standby requires wal_level >= logical on the primary",
		"pg17": `logical decoding on standby requires "wal_level" >= "logical" on the primary`,
		"pg19": `logical decoding on standby requires "effective_wal_level" >= "logical" on the primary`,
	} {
		t.Run(name, func(t *testing.T) {
			err := &pgconn.PgError{
				Severity: "ERROR",
				Code:     pgerrcode.ObjectNotInPrerequisiteState,
				Message:  message,
			}
			errorClass, errInfo := GetErrorClass(t.Context(),
				shared.WrapError("slot error", fmt.Errorf("[slot] error creating replication slot: %w", err)))
			assert.Equal(t, ErrorNotifyReplicationStandbySetup, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   pgerrcode.ObjectNotInPrerequisiteState,
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestPostgresCreatingSlotOnReader(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.InternalError,
		Message: `ERROR: Creating logical replication slot peerflow_slot_mirror_1cd7f87b__d143__4cea__a247__a2acc5f5b746
		is not supported on the Multi-AZ DB cluster reader node.
		Create the replication slot from the writer node instead. (SQLSTATE XX000)`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("slot error: [slot] error creating replication slot: %w", err))
	assert.Equal(t, ErrNotifyPostgresCreatingSlotOnReader, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresAlterPublicationInReadOnlyTransactionShouldBeRecoverable(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.ReadOnlySQLTransaction,
		Message:  "cannot execute ALTER PUBLICATION in a read-only transaction",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to alter publication: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.ReadOnlySQLTransaction,
	}, errInfo, "Unexpected error info")
}

func TestPostgresCopyFromInReadOnlyTransactionStaysOther(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.ReadOnlySQLTransaction,
		Message:  "cannot execute COPY FROM in a read-only transaction",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to sync records: failed to copy records into destination table: %w", err))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.ReadOnlySQLTransaction,
	}, errInfo, "Unexpected error info")
}

func TestPostgresStaleFileHandleErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a stale file handle error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  `could not stat file "pg_logical/snapshots/1B6-2A845058.snap": Stale file handle`,
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresReorderbufferSpillFileBadAddressErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a "could not read from reorderbuffer spill file: Bad address" error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  "could not read from reorderbuffer spill file: Bad address",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresReorderbufferSpillFileBadFileDescriptorErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a "could not read from reorderbuffer spill file: Bad file descriptor" error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  "could not read from reorderbuffer spill file: Bad file descriptor",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresReorderBufferIterTXNNextResourceUnavailableShouldBeRecoverable(t *testing.T) {
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message: "Unable to restore changes for xid 468194444. " +
				"Restored 10/9 changes from disk and currently at segno 8846. Resource temporarily unavailable",
			Routine: "ReorderBufferIterTXNNext",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestUndefinedObjectWithoutPublicationErrorIsNotifyConnectivity(t *testing.T) {
	// Simulate an "undefined object" error without publication related message
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.UndefinedObject,
		Message:  "SomeErrorHere",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.UndefinedObject,
	}, errInfo, "Unexpected error info")
}

func TestPostgresQueryCancelledDuringWalShouldBeNotifyConnectivity(t *testing.T) {
	// Simulate a query cancelled error during WAL
	err := exceptions.NewPostgresWalError(fmt.Errorf("testing query cancelled during WAL"), &pgproto3.ErrorResponse{
		Severity: "ERROR",
		Code:     pgerrcode.QueryCanceled,
		Message:  "canceling statement due to user request",
	})
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.QueryCanceled,
	}, errInfo, "Unexpected error info")
}

func TestRandomErrorShouldBeOther(t *testing.T) {
	// Simulate a random error
	err := fmt.Errorf("some random error")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "UNKNOWN",
	}, errInfo, "Unexpected error info")
}

func TestPeerCreateTimeoutErrorShouldBeConnectivity(t *testing.T) {
	// Simulate a peer create timeout error, this is just a unit test, maybe we should try recreating this error in a more realistic way
	err := exceptions.NewPeerCreateError(context.DeadlineExceeded)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in peer create: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "CONTEXT_DEADLINE_EXCEEDED",
	}, errInfo, "Unexpected error info")
}

func TestConnectionResetDuringPeerCreateShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	err := exceptions.NewPeerCreateError(
		fmt.Errorf("failed to open connection to ClickHouse peer: failed to ping to ClickHouse peer: read: %w", syscall.ECONNRESET),
	)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to recreate destination connector: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceNet,
		Code:   syscall.ECONNRESET.Error(),
	}, errInfo, "Unexpected error info")
}

func TestConnectionResetFromSourceShouldBeIgnored(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("failed to pull records: read tcp 10.0.0.1:5432: %w", syscall.ECONNRESET)
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorIgnoreConnTemporary, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceNet,
		Code:   syscall.ECONNRESET.Error(),
	}, errInfo, "Unexpected error info")
}

func TestPostgresCouldNotFindRecordWalErrorShouldBeRecoverable(t *testing.T) {
	// Simulate a "could not find record while sending logically-decoded data" error
	err := &exceptions.PostgresWalError{
		Msg: &pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.InternalError,
			Message:  "could not find record while sending logically-decoded data: missing contrecord at 6410/14023FF0",
		},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in WAL: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestNeonQuotaExceededErrorShouldBeConnectivity(t *testing.T) {
	// Simulate a Neon quota exceeded error
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.InternalError,
		Message:  "Your account or project has exceeded the compute time quota. Upgrade your plan to increase limits.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewPeerCreateError(fmt.Errorf("failed to create connection: failed to connect to `<user, host>: server error: `: %w", err)))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.InternalError,
	}, errInfo, "Unexpected error info")
}

func TestPostgresConnectionRefusedErrorShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	config, err := pgx.ParseConfig("postgres://localhost:1001/db")
	require.NoError(t, err)
	_, err = pgx.ConnectConfig(t.Context(), config)
	require.Error(t, err, "Expected connection refused error")
	t.Logf("Error: %v", err)
	for _, e := range []error{err, exceptions.NewPeerCreateError(err)} {
		t.Run(fmt.Sprintf("Testing error: %T", e), func(t *testing.T) {
			t.Parallel()

			errorClass, errInfo := GetErrorClass(t.Context(), err)
			assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceNet,
				Code:   "connect: connection refused",
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestClickHouseViewShouldBeDestinationModified(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    48,
		Message: "Alter of type 'ADD_COLUMN' is not supported by storage View",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to push records: %w", err))
	assert.Equal(t, ErrorNotifyDestinationModified, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "48",
	}, errInfo, "Unexpected error info")
}

func TestClickHouseUnknownTableShouldBeDestinationModified(t *testing.T) {
	// Simulate an unknown table error
	err := &clickhouse.Exception{
		Code:    60,
		Message: "Table abc does not exist.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf("failed to normalize records: %w", err)))
	assert.Equal(t, ErrorNotifyDestinationModified, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "60",
	}, errInfo, "Unexpected error info")
}

func TestClickHouseUnkownTableWhilePushingToViewShouldBeNotifyMVNow(t *testing.T) {
	// Simulate an unknown table error while pushing to view
	err := &clickhouse.Exception{
		Code: 60,
		//nolint:lll
		Message: "Table abc does not exist. Maybe you meant abc2?: while executing 'FUNCTION func()': while pushing to view some_mv (some-uuid-here)",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf("failed to normalize records: %w",
			peerdb_clickhouse.NewExecError(err, peerdb_clickhouse.ExecTraits{View: true}))))
	assert.Equal(t, ErrorNotifyMVOrView, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "60",
	}, errInfo, "Unexpected error info")
}

func TestNonClassifiedNormalizeErrorShouldBeNotifyMVNow(t *testing.T) {
	// Simulate an unclassified normalize error
	err := &clickhouse.Exception{
		Code:    207,
		Message: "JOIN  ANY LEFT JOIN ... ON a.id = b.b_id ambiguous identifier 'c_id'. In scope SELECT ...",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf("failed to normalize records: %w", err)))
	assert.Equal(t, ErrorNotifyMVOrView, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "207",
	}, errInfo, "Unexpected error info")
}

func TestErrIncorrectDataWithMVErrorShouldBeNotifyMV(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    int32(chproto.ErrIncorrectData),
		Message: "REDACTED",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf("failed to normalize records: %w",
			peerdb_clickhouse.NewExecError(err, peerdb_clickhouse.ExecTraits{View: true}))))
	assert.Equal(t, ErrorNotifyMVOrView, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrIncorrectData)),
	}, errInfo, "Unexpected error info")
}

func TestErrIncorrectDataCannotParseJSONShouldNotify(t *testing.T) {
	redactedErr := peerdb_clickhouse.NewExecError(&clickhouse.Exception{
		Code:    int32(chproto.ErrIncorrectData),
		Message: "REDACTED",
	}, peerdb_clickhouse.ExecTraits{JSONParse: true})
	wrappedErr := shared.WrapError("failed to sync records",
		exceptions.NewClickHouseQRepSyncError(redactedErr, "tbl", "db"))
	errorClass, errInfo := GetErrorClass(t.Context(), wrappedErr)
	assert.Equal(t, ErrorNotifyDestinationModified, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "117",
	}, errInfo, "Unexpected error info")
}

func TestErrIncorrectDataCannotParseJSONFromPeerDBJSONCastShouldBeOther(t *testing.T) {
	execErr := peerdb_clickhouse.NewExecError(&clickhouse.Exception{
		Code:    int32(chproto.ErrIncorrectData),
		Message: "REDACTED",
	}, peerdb_clickhouse.ExecTraits{JSONParse: true, JSONCast: true})
	wrappedErr := shared.WrapError("failed to sync records",
		exceptions.NewClickHouseQRepSyncError(execErr, "tbl", "db"))
	errorClass, errInfo := GetErrorClass(t.Context(), wrappedErr)
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "117",
	}, errInfo, "Unexpected error info")
}

func TestNonClassifiedNonNormalizeErrorShouldBeOtherWithSourceClickHouse(t *testing.T) {
	// Simulate an unclassified non-normalize error
	err := &clickhouse.Exception{
		Code:    -1,
		Message: "Some random exception",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("random exception: %w", err))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "-1",
	}, errInfo, "Unexpected error info")
}

func TestNumericTruncateOrOutOfRangeWarningShouldBeLossyConversion(t *testing.T) {
	for code, err := range map[string]error{
		"NUMERIC_TRUNCATED":    exceptions.NewNumericTruncatedError(errors.New("testing numeric truncated warning"), "tableA1", "columnB2"),
		"NUMERIC_OUT_OF_RANGE": exceptions.NewNumericOutOfRangeError(errors.New("testing numeric out of range warning"), "tableA1", "columnB2"),
	} {
		t.Run(code, func(t *testing.T) {
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("lossy conversion: %w", err))
			assert.Equal(t, ErrorLossyConversion, errorClass, "Unexpected error class")
			assert.Equal(t, ErrorInfo{
				Source: "typeConversion",
				Code:   code,
				AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
					ErrorAttributeKeyTable:  "tableA1",
					ErrorAttributeKeyColumn: "columnB2",
				},
			}, errInfo, "Unexpected error info")
		})
	}
}

func TestTemporalKnownErrorsShouldBeCorrectlyClassified(t *testing.T) {
	type classAndInfo struct {
		errorClass ErrorClass
		errInfo    ErrorInfo
	}
	for code, cinfo := range map[exceptions.ApplicationErrorType]classAndInfo{
		exceptions.ApplicationErrorTypeIrrecoverableInvalidSnapshot: {
			errorClass: ErrorNotifyInvalidSnapshotIdentifier,
			errInfo: ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   exceptions.ApplicationErrorTypeIrrecoverableInvalidSnapshot.String(),
			},
		},
		exceptions.ApplicationErrorTypeIrrecoverableCouldNotImportSnapshot: {
			errorClass: ErrorNotifyInvalidSnapshotIdentifier,
			errInfo: ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   exceptions.ApplicationErrorTypeIrrecoverableCouldNotImportSnapshot.String(),
			},
		},
		exceptions.ApplicationErrorTypeIrrecoverableMissingTables: {
			errorClass: ErrorNotifySourceTableMissing,
			errInfo: ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   exceptions.ApplicationErrorTypeIrrecoverableMissingTables.String(),
			},
		},
		exceptions.ApplicationErrorTypeIrrecoverableExistingSlot: {
			errorClass: ErrorNotifyConnectivity,
			errInfo: ErrorInfo{
				Source: ErrorSourcePostgres,
				Code:   exceptions.ApplicationErrorTypeIrrecoverableExistingSlot.String(),
			},
		},
		exceptions.ApplicationErrorTypeIrrecoverableSnapshotNoProgress: {
			errorClass: ErrorNotifySnapshotNoProgress,
			errInfo: ErrorInfo{
				Source: ErrorSourceOther,
				Code:   exceptions.ApplicationErrorTypeIrrecoverableSnapshotNoProgress.String(),
			},
		},
	} {
		t.Run(code.String(), func(t *testing.T) {
			errorClass, errInfo := GetErrorClass(t.Context(), temporal.NewNonRetryableApplicationError(
				"irrecoverable error",
				code.String(),
				nil,
			))
			assert.Equal(t, cinfo.errorClass, errorClass, "Unexpected error class")
			assert.Equal(t, cinfo.errInfo, errInfo, "Unexpected error info")
		})
	}
}

func TestTemporalKnownIrrecoverableErrorTypesHaveCorrectClassification(t *testing.T) {
	for _, code := range exceptions.IrrecoverableApplicationErrorTypesList {
		t.Run(code, func(t *testing.T) {
			errorClass, errInfo := GetErrorClass(t.Context(), temporal.NewNonRetryableApplicationError("unknown", code, nil))
			assert.NotEqual(t, ErrorOther, errorClass, "Error class should not be other")
			assert.NotEqual(t, ErrorSourceTemporal, errInfo.Source)
		})
	}
}

func TestTemporalUnknownErrorShouldBeOther(t *testing.T) {
	errorClass, errInfo := GetErrorClass(t.Context(), temporal.NewNonRetryableApplicationError("irrecoverable error", "UNKNOWN_ERROR", nil))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceTemporal,
		Code:   "UNKNOWN_ERROR",
	}, errInfo, "Unexpected error info")
}

func TestMongoShutdownInProgressErrorShouldBeIgnored(t *testing.T) {
	// Simulate a MongoDB shutdown in progress error (quiesce mode)
	de := driver.Error{
		Code: 0,
		//nolint:lll
		Message: "connection pool for <host>:<port> was cleared because another operation failed with: (ShutdownInProgress) The server is in quiesce mode and will shut down",
	}
	err := mongo.CommandError{
		Message: de.Message,
		Code:    de.Code,
		Wrapped: de,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	assert.Equal(t, ErrorIgnoreConnTemporary, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "0",
	}, errInfo, "Unexpected error info")
}

func TestMongosShutdownInProgressDuringHandshakeShouldBeIgnored(t *testing.T) {
	shutdownErr := driver.Error{
		Code:    91,
		Name:    "ShutdownInProgress",
		Message: "Mongos is in quiesce mode and will shut down",
	}
	connErr := topology.ConnectionError{Wrapped: fmt.Errorf("handshake failure: %w", shutdownErr)}
	// the driver wraps network errors without a code, which hides the inner code from mongo.CommandError
	networkErr := driver.Error{
		//nolint:lll
		Message: "connection() error occurred during connection handshake: handshake failure: (ShutdownInProgress) Mongos is in quiesce mode and will shut down",
		Labels:  []string{driver.NetworkError},
		Wrapped: connErr,
	}
	cmdErr := mongo.CommandError{
		Code:    networkErr.Code,
		Message: networkErr.Message,
		Labels:  networkErr.Labels,
		Name:    networkErr.Name,
		Wrapped: networkErr,
	}
	err := fmt.Errorf("connection to source down: %w", fmt.Errorf("failed to ping MongoDB: %w", cmdErr))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorIgnoreConnTemporary, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "0",
	}, errInfo, "Unexpected error info")
}

func TestMongoPingWriteTimeoutShouldBeRecoverable(t *testing.T) {
	connErr := topology.ConnectionError{
		ConnectionID: "newcomer-shard-00-01.hilcj.mongodb.net:27017[-9]",
		Wrapped: fmt.Errorf("%w: client timed out waiting for server response: "+
			"write tcp 192.0.2.78:60758->198.51.100.212:27017: write: connection timed out", context.DeadlineExceeded),
	}
	// the driver wraps network errors without a code and copies the connection error text into the message
	networkErr := driver.Error{
		//nolint:lll // production error text
		Message: "connection(newcomer-shard-00-01.hilcj.mongodb.net:27017[-9]) unable to write wire message to network: context deadline exceeded: client timed out waiting for server response: write tcp 192.0.2.78:60758->198.51.100.212:27017: write: connection timed out",
		Labels:  []string{driver.NetworkError},
		Wrapped: connErr,
	}
	cmdErr := mongo.CommandError{
		Code:    networkErr.Code,
		Message: networkErr.Message,
		Labels:  networkErr.Labels,
		Name:    networkErr.Name,
		Wrapped: networkErr,
	}
	err := fmt.Errorf("connection to source down: %w", fmt.Errorf("failed to ping MongoDB: %w", cmdErr))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	require.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	require.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "0",
	}, errInfo, "Unexpected error info")
}

func TestMongoPoolErrorShouldBeRecoverable(t *testing.T) {
	//nolint:lll
	err := fmt.Errorf("change stream error: connection pool for abc.123.mongodb.net:27017 was cleared because another operation failed with: (InterruptedDueToReplStateChange) operation was interrupted")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "POOL_CLEARED_ERROR(11602)",
	}, errInfo, "Unexpected error info")
}

func TestMongoKeyNotFoundShouldBeRecoverable(t *testing.T) {
	err := mongo.CommandError{
		Code:    211,
		Message: "(KeyNotFound) No keys found for HMAC that is valid for time",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to create change stream: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "211",
	}, errInfo)
}

func TestMongoRetryChangeStreamShouldBeRecoverable(t *testing.T) {
	err := mongo.CommandError{
		Code:    234,
		Name:    "RetryChangeStream",
		Message: "Optimized change-stream updateLookup was disabled; resuming on the legacy path",
		Labels:  []string{"ResumableChangeStreamError"},
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "234",
	}, errInfo)
}

func TestMongoCursorErrors(t *testing.T) {
	err := mongo.CommandError{
		Code:    6,
		Message: "(HostUnreachable) Error on remote shard test.mongodb.net:27017 :: caused by :: interrupted at shutdown",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("cursor error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "6",
	}, errInfo)

	err = mongo.CommandError{
		Code:    43,
		Message: "cursor id 1234567890 not found",
	}
	errorClass, errInfo = GetErrorClass(t.Context(), fmt.Errorf("cursor error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "43",
	}, errInfo)
}

func TestMongoPooledConnectionAcquisitionExceededTimeLimitShouldBeRecoverable(t *testing.T) {
	err := mongo.CommandError{
		Code:    407,
		Name:    "PooledConnectionAcquisitionExceededTimeLimit",
		Message: "Couldn't get a connection within the time limit",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to create change stream: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "407",
	}, errInfo)
}

func TestMongoInvalidResumeTokenShouldNotifyChangeStreamHistoryLost(t *testing.T) {
	// Name stays empty because DocumentDB sends no codeName
	err := mongo.CommandError{
		Code:    9,
		Message: "Invalid resume token: {_data: '82F54892F8B8B8D4C53CCAEF364BB84E'}",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to create change stream: %w", err))
	assert.Equal(t, ErrorNotifyChangeStreamHistoryLost, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "9",
	}, errInfo, "Unexpected error info")
}

func TestMongoFailedToParseWithoutResumeTokenStaysOther(t *testing.T) {
	err := mongo.CommandError{
		Code:    9,
		Name:    "FailedToParse",
		Message: "unknown operator: $notAnOperator",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to create change stream: %w", err))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "9",
	}, errInfo, "Unexpected error info")
}

func TestMongoSocketIOErrorShouldBeRecoverable(t *testing.T) {
	err := mongo.CommandError{
		Code:    29,
		Message: "Socket IO error",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "29",
	}, errInfo, "Unexpected error info")
}

func TestMongoNonExistentPathWithoutSocketIOErrorStaysOther(t *testing.T) {
	err := mongo.CommandError{
		Code:    29,
		Name:    "NonExistentPath",
		Message: "cannot use the part (a) of (a.b) to traverse the element",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "29",
	}, errInfo, "Unexpected error info")
}

func TestMongoConnectionClosedShouldBeRecoverable(t *testing.T) {
	err := mongo.CommandError{
		Code:    36,
		Message: "Connection closed",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	require.Equal(t, ErrorRetryRecoverable, errorClass)
	require.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "36",
	}, errInfo)
}

func TestMongoRemoteChangeDetectedWithoutConnectionClosedStaysOther(t *testing.T) {
	err := mongo.CommandError{
		Code:    36,
		Name:    "RemoteChangeDetected",
		Message: "remote change detected",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	require.Equal(t, ErrorOther, errorClass)
	require.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "36",
	}, errInfo)
}

func TestMongoMaxTimeMSExpiredWaitingForSnapshotShouldBeRecoverable(t *testing.T) {
	// the driver wraps every MaxTimeMSExpired error with context.DeadlineExceeded
	err := mongo.CommandError{
		Code: 50,
		Name: "MaxTimeMSExpired",
		Message: "Error waiting for snapshot not less than { ts: Timestamp(1794773779, 657), t: -1 }, " +
			"current relevant optime is { ts: Timestamp(1794773689, 892), t: 85 }. :: caused by :: operation exceeded time limit",
		Wrapped: context.DeadlineExceeded,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("client-side update lookup failed: %w", err))
	require.Equal(t, ErrorRetryRecoverable, errorClass)
	require.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "50",
	}, errInfo)
}

func TestMongoMaxTimeMSExpiredOtherwiseStaysOther(t *testing.T) {
	err := mongo.CommandError{
		Code:    50,
		Name:    "MaxTimeMSExpired",
		Message: "operation exceeded time limit",
		Wrapped: context.DeadlineExceeded,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("change stream error: %w", err))
	require.Equal(t, ErrorOther, errorClass)
	require.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "50",
	}, errInfo)
}

func TestMongoTooManyCursorsOpenedShouldNotifyUser(t *testing.T) {
	// Name stays empty because DocumentDB sends no codeName
	err := mongo.CommandError{
		Code:    2,
		Message: "Cannot open a new cursor since too many cursors are already opened",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to create change stream: %w", err))
	assert.Equal(t, ErrorNotifyTooManyCursorsOpened, errorClass, "Unexpected error class")
	assert.Equal(t, NotifyUser, errorClass.ErrorAction(), "Unexpected error action")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "2",
	}, errInfo, "Unexpected error info")
}

func TestMongoTLSInvalidServerCertSignatureShouldBeRecoverable(t *testing.T) {
	de := driver.Error{
		Labels: []string{driver.NetworkError},
		Wrapped: topology.ConnectionError{
			Wrapped: errors.New(
				"failed to configure TLS for pl-1-us-east-1.xxxx.mongodb.net:1234: " +
					"tls: invalid signature by the server certificate: crypto/rsa: verification error"),
		},
	}
	err := mongo.CommandError{
		Code:    de.Code,
		Message: de.Message,
		Labels:  de.Labels,
		Wrapped: de,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to create change stream: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "0",
	}, errInfo)
}

func TestAuroraMySQLZeroDowntimePatchErrorShouldBeRecoverable(t *testing.T) {
	// Simulate Aurora MySQL Zero Downtime Patch error
	mysqlErr := &mysql.MyError{
		Code:    1105, // ER_UNKNOWN_ERROR
		State:   "HY000",
		Message: "The last transaction was aborted due to Zero Downtime Patch. Please retry.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("mysql error: %w", mysqlErr))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "1105",
	}, errInfo, "Unexpected error info")
}

func TestAuroraMySQLZeroDowntimeRestartErrorShouldBeRecoverable(t *testing.T) {
	// Simulate Aurora MySQL Zero Downtime Restart error
	mysqlErr := &mysql.MyError{
		Code:    1105, // ER_UNKNOWN_ERROR
		State:   "HY000",
		Message: "The last transaction was aborted due to Zero Downtime Restart. Please retry.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("mysql errors: %w", mysqlErr))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "1105",
	}, errInfo, "Unexpected error info")
}

func TestMySQLServerOfflineModeShouldBeConnectivity(t *testing.T) {
	// Server rejects connections while an administrator has offline_mode enabled,
	// e.g. during managed-provider maintenance or failover.
	mysqlErr := &mysql.MyError{
		Code:    3032, // ER_SERVER_OFFLINE_MODE
		State:   "HY000",
		Message: "The server is currently in offline mode",
	}
	err := fmt.Errorf("connection to source down: %w",
		exceptions.NewMySQLExecuteError(fmt.Errorf("handleAuthResult: readAuthResult: %w", mysqlErr)))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "3032",
	}, errInfo, "Unexpected error info")
}

func TestMySQLProxyMaxConnectTimeoutShouldBeConnectivity(t *testing.T) {
	// ProxySQL reports 9001 when it cannot hand out a backend connection from the hostgroup
	// within the connect timeout. This is not a native MySQL error code.
	mysqlErr := &mysql.MyError{
		Code:    9001,
		State:   "HY000",
		Message: "Max connect timeout reached while reaching hostgroup 1 after 5000ms",
	}
	err := fmt.Errorf("connection to source down: %w", exceptions.NewMySQLExecuteError(mysqlErr))
	require.Equal(t, "connection to source down: MySQL execute error: "+
		"ERROR 9001 (HY000): Max connect timeout reached while reaching hostgroup 1 after 5000ms",
		err.Error(), "Unexpected error message")

	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, NotifyUser, errorClass.ErrorAction(), "9001 must notify the user, not page telemetry")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "9001",
	}, errInfo, "Unexpected error info")

	var appErr *temporal.ApplicationError
	assert.NotErrorAs(t, err, &appErr, "Error should not be a non-retryable application error")
}

func TestMySQLUnrelated9001ShouldFallThroughToOther(t *testing.T) {
	// 9001 sits outside MySQL's own error-number space, so a different middle entity may reuse it
	// for something that is not a connectivity blip. Without the connect-timeout wording those must
	// stay unclassified instead of reaching the user as a bogus connectivity notification.
	mysqlErr := &mysql.MyError{
		Code:    9001,
		State:   "HY000",
		Message: "Unable to parse query",
	}
	err := fmt.Errorf("failed in pull records: %w", exceptions.NewMySQLExecuteError(mysqlErr))

	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, NotifyTelemetry, errorClass.ErrorAction(), "an unrelated 9001 should stay on telemetry")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "9001",
	}, errInfo, "Unexpected error info")
}

func TestMySQLBinlogEventExceededMaxAllowedPacket(t *testing.T) {
	// Error 1236 caused by a binlog event larger than max_allowed_packet should be
	// classified separately from generic binlog invalidation.
	mysqlErr := &mysql.MyError{
		Code:  1236, // ER_MASTER_FATAL_ERROR_READING_BINLOG
		State: "HY000",
		Message: "log event entry exceeded max_allowed_packet; Increase max_allowed_packet on source; " +
			"the first event 'mysql-bin.168301' at 1789438008, the last event read from " +
			"'/app/work2/binlogs/mysql-bin.168301' at 2333874086, the last byte read from " +
			"'/app/work2/binlogs/mysql-bin.168301' at 2333874105.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed in pull records: %w", mysqlErr))
	assert.Equal(t, ErrorNotifyBinlogEventExceededMaxAllowedPacket, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "1236",
	}, errInfo, "Unexpected error info")

	// A 1236 without the max_allowed_packet signature should still be generic binlog invalidation.
	genericErr := &mysql.MyError{
		Code:    1236,
		State:   "HY000",
		Message: "Could not find first log file name in binary log index file",
	}
	errorClass, errInfo = GetErrorClass(t.Context(), fmt.Errorf("mysql error: %w", genericErr))
	assert.Equal(t, ErrorNotifyBinlogInvalid, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "1236",
	}, errInfo, "Unexpected error info")
}

func TestMySQLLockWaitTimeout(t *testing.T) {
	mysqlErr := &mysql.MyError{
		Code:    1205, // ER_LOCK_WAIT_TIMEOUT
		State:   "HY000",
		Message: "Lock wait timeout exceeded; try restarting transaction",
	}
	err := exceptions.NewMySQLExecuteError(mysqlErr)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("connection to source down: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "1205",
	}, errInfo, "Unexpected error info")
}

func TestMySQLNoSpaceLeftOnDevice(t *testing.T) {
	mysqlErr := &mysql.MyError{
		Code:    14, // EE_CANT_CHSIZE
		State:   "HY000",
		Message: "Can't change size of file (OS errno 28 - No space left on device)",
	}
	err := exceptions.NewMySQLExecuteError(fmt.Errorf("ReadPacket: %w", mysqlErr))
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error in CDC: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "14",
	}, errInfo, "Unexpected error info")

	// same code without the disk full message stays unclassified
	mysqlErr.Message = "Can't change size of file (OS errno 13 - Permission denied)"
	errorClass, _ = GetErrorClass(t.Context(), exceptions.NewMySQLExecuteError(mysqlErr))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
}

func TestMySQLSecureTransportRequired(t *testing.T) {
	mysqlErr := &mysql.MyError{
		Code:    3159, // ER_SECURE_TRANSPORT_REQUIRED
		State:   "HY000",
		Message: "Connections using insecure transport are prohibited while --require_secure_transport=ON.",
	}
	err := exceptions.NewMySQLExecuteError(fmt.Errorf("handleAuthResult: %w", mysqlErr))
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("connection to source down: %w", err))
	assert.Equal(t, ErrorNotifyMySQLSecureTransportRequired, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "3159",
	}, errInfo, "Unexpected error info")
}

func TestMySQLAccountLocked(t *testing.T) {
	for _, tc := range []struct {
		message string
		code    uint16
	}{
		{code: 3118, message: "Access denied for user 'peerdb_user'@'192.0.2.74'. Account is locked."},
		{code: 4151, message: "Access denied, this account is locked"},
	} {
		t.Run(strconv.Itoa(int(tc.code)), func(t *testing.T) {
			mysqlErr := &mysql.MyError{Code: tc.code, State: "HY000", Message: tc.message}
			err := exceptions.NewMySQLExecuteError(pErrors.Trace(fmt.Errorf("handleAuthResult: %w", mysqlErr)))
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("connection to source down: %w", err))
			require.Equal(t, ErrorNotifyConnectivity, errorClass)
			require.Equal(t, ErrorInfo{
				Source: ErrorSourceMySQL,
				Code:   strconv.Itoa(int(tc.code)),
			}, errInfo)
		})
	}
}

func TestMySQLServerTLSNotSupported(t *testing.T) {
	handshakeErr := pErrors.Trace(fmt.Errorf("readInitialHandshake: %w",
		errors.New("the MySQL Server does not support TLS required by the client")))
	errorClass, errInfo := GetErrorClass(t.Context(), exceptions.NewMySQLExecuteError(handshakeErr))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "EXECUTE_ERROR",
	}, errInfo)
}

func TestMySQLBinlogChecksumMismatch(t *testing.T) {
	err := exceptions.NewMySQLExecuteError(
		fmt.Errorf("failed checksum for WriteRowsEventV2, log pos 12345: %v", replication.ErrChecksumMismatch),
	)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed in pull records: %w", err))
	assert.Equal(t, ErrorNotifyBinlogInvalid, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "BINLOG_CHECKSUM_MISMATCH",
	}, errInfo, "Unexpected error info")
}

func TestMySQLExecuteError(t *testing.T) {
	err := exceptions.NewMySQLExecuteError(
		tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"},
	)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("mysql error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "EXECUTE_ERROR",
	}, errInfo, "Unexpected error info")

	err = exceptions.NewMySQLExecuteError(
		tls.RecordHeaderError{Msg: "unsupported SSLv2 handshake received"},
	)
	errorClass, errInfo = GetErrorClass(t.Context(), fmt.Errorf("mysql error: %w", err))
	assert.Equal(t, ErrorOther, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "EXECUTE_ERROR",
	}, errInfo, "Unexpected error info")

	err = exceptions.NewMySQLExecuteError(context.DeadlineExceeded)
	errorClass, errInfo = GetErrorClass(t.Context(), fmt.Errorf("mysql error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "EXECUTE_ERROR",
	}, errInfo, "Unexpected error info")

	tlsErr := tls.RecordHeaderError{Msg: "remote error: tls: error decoding message"}
	innerErr := pErrors.Wrapf(mysql.ErrBadConn, "io.ReadFull(header) failed. err %v", tlsErr)
	err = exceptions.NewMySQLExecuteError(pErrors.Errorf("failed to set @slave_gtid_strict_mode=1: %v", innerErr))
	errorClass, errInfo = GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "EXECUTE_ERROR",
	}, errInfo)

	err = exceptions.NewMySQLExecuteError(fmt.Errorf("invalid compressed sequence 0 != 1"))
	wrappedErrInner := fmt.Errorf("failed to get schema for watermark table eesb.customers: %w", err)
	wrappedErrOuter := fmt.Errorf("failed to sync records: %w", wrappedErrInner)
	errorClass, errInfo = GetErrorClass(t.Context(), wrappedErrOuter)
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "EXECUTE_ERROR",
	}, errInfo)
}

func TestTLSRecordVersionMismatch(t *testing.T) {
	t.Parallel()

	recordErr := tls.RecordHeaderError{
		Msg:          "received record with version 0 when expecting version 303",
		RecordHeader: [5]byte{0x45, 0x00, 0x00, 0x00, 0x66},
	}
	recoverable := ErrorInfo{
		Source: ErrorSourceNet,
		Code:   "tls.RecordHeaderError",
	}

	// Postgres CDC source creation, as logged by the SyncFlow activity
	cdcErr := fmt.Errorf("error checking publish_via_partition_root for publication %s: %w", "test_publication", recordErr)
	errorClass, errInfo := GetErrorClass(t.Context(), cdcErr)
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, recoverable, errInfo)

	errorClass, errInfo = GetErrorClass(t.Context(), fmt.Errorf("failed in pull records when: %w", cdcErr))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, recoverable, errInfo)

	// A tunnel already known to be bad keeps its SSH classification
	errorClass, errInfo = GetErrorClass(t.Context(),
		exceptions.NewSSHTunnelConnectionError(fmt.Errorf("ReceiveMessage failed: %w", recordErr)))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceSSH,
		Code:   "TUNNEL_CONNECTION_LOST",
	}, errInfo)

	// Other record header errors are not covered
	errorClass, errInfo = GetErrorClass(t.Context(),
		fmt.Errorf("error getting major version: %w", tls.RecordHeaderError{Msg: "oversized record received with length 20527"}))
	assert.Equal(t, ErrorOther, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "UNKNOWN",
	}, errInfo)
}

func TestClickHouseTooManyPartsWithTableName(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrTooManyParts),
		//nolint:lll
		Message: "Too many parts (3025 with average size of 65.51 MiB) in table 'ss_replica.posts_resync (db2b0f62-f577-4116-8b5d-e0f760a42bee)'. Merges are processing significantly slower than inserts",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), exceptions.NewClickHouseQRepSyncError(err, "", ""))
	assert.Equal(t, ErrorNotifyTooManyPartsError, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrTooManyParts)),
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "ss_replica.posts_resync (db2b0f62-f577-4116-8b5d-e0f760a42bee)",
		},
	}, errInfo)
}

func TestClickHouseTooManyTablesDuringTableCreationShouldNotifyUser(t *testing.T) {
	t.Parallel()

	chErr := &clickhouse.Exception{
		Code: int32(chproto.ErrTooManyTables),
		//nolint:lll
		Message: "Too many tables. The limit (server configuration parameter `max_table_num_to_throw`) is set to 500, the current number is 500",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), exceptions.NewClickHouseNormalizedTableCreationError(
		fmt.Errorf("[clickhouse] error while creating destination ClickHouse table: %w", chErr), "test"))
	assert.Equal(t, ErrorNotifyClickHouseError, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrTooManyTables)),
	}, errInfo)
}

func TestInvalidRawSQLSettingDuringTableCreationShouldNotifyUser(t *testing.T) {
	t.Parallel()

	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("error while generating create table sql: %w",
		exceptions.NewClickHouseNormalizedTableCreationError(peerdb_clickhouse.ValidateExpression("id) --"), "test")))
	assert.Equal(t, ErrorNotifyInvalidDestinationTableDefinition, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "UNKNOWN",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "test",
		},
	}, errInfo)
}

func TestClickHouseTooManyPartsWithoutTableName(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrTooManyParts),
		//nolint:lll
		Message: "Too many partitions for single INSERT block (more than 9999). The limit is controlled by 'max_partitions_per_insert_block' setting.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), exceptions.NewClickHouseQRepSyncError(err, "", ""))
	assert.Equal(t, ErrorNotifyTooManyPartsError, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrTooManyParts)),
	}, errInfo)
}

func TestClickHouseFailedToLoadAllDataPartsShouldNotifyUser(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    int32(chproto.ErrUnfinished),
		Message: "Failed to load all data parts",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("clickhouse error: %w", err))
	assert.Equal(t, ErrorNotifyClickHouseError, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrUnfinished)),
	}, errInfo)
}

func TestClickHouseOtherUnfinishedShouldBeRecoverable(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    int32(chproto.ErrUnfinished),
		Message: "some other unfinished error",
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("clickhouse error: %w", err))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrUnfinished)),
	}, errInfo)
}

func TestClickHouseLockingAttemptForAlterTimedOutShouldBeRecoverable(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrDeadlockAvoided),
		//nolint:lll
		Message: `Locking attempt for ALTER on "my_database.my_table" has timed out! (120000 ms) Possible deadlock avoided. Client should retry.`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf(
		"failed to push records: failed to sync schema changes: failed to add column case_number for table my_table: %w", err,
	))
	assert.Equal(t, ErrorRetryRecoverable, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrDeadlockAvoided)),
	}, errInfo, "Unexpected error info")
}

func TestMySQLUnsupportedDDLShouldNotifyUser(t *testing.T) {
	err := exceptions.NewMySQLUnsupportedDDLError("test_db.test_table")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("mysql error: %w", err))
	assert.Equal(t, ErrorNotifyBinlogRowMetadataInvalid, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_SCHEMA_CHANGE",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "test_db.test_table",
		},
	}, errInfo)
}

func TestMySQLDateIntoTimestampShouldNotifyUnsupportedSchemaChange(t *testing.T) {
	t.Parallel()

	// before the converter wraps it, the date-only value surfaces as a bare parse error
	bare := errors.New(
		`[cdc] failed to pull records: parsing time "2012-04-15" as "2006-01-02 15:04:05.999999": cannot parse "" as "15"`)
	errorClass, _ := GetErrorClass(t.Context(), bare)
	assert.Equal(t, ErrorOther, errorClass)

	err := exceptions.NewMySQLIncompatibleColumnTypeError(
		"yamanai.squushy_overtide", "gamily", mysql.MYSQL_TYPE_DATE, "string", "timestamp")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("[cdc] failed to pull records: %w", err))
	assert.Equal(t, ErrorUnsupportedSchemaChange, errorClass)
	assert.Equal(t, NotifyUser, errorClass.ErrorAction())
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_SCHEMA_CHANGE",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable:  "yamanai.squushy_overtide",
			ErrorAttributeKeyColumn: "gamily",
		},
	}, errInfo)
}

func TestPublicationMissingError(t *testing.T) {
	err := exceptions.NewPublicationMissingError("test_pub")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("pull failed: %w", err))
	assert.Equal(t, ErrorNotifyPublicationMissing, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   "irrecoverable_publication_missing",
	}, errInfo)
}

func TestSlotMissingError(t *testing.T) {
	err := exceptions.NewSlotMissingError("test_slot")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("pull failed: %w", err))
	assert.Equal(t, ErrorNotifyReplicationSlotMissing, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   "irrecoverable_slot_missing",
	}, errInfo)
}

func TestMongoClientDisconnectedShouldBeInternal(t *testing.T) {
	err := fmt.Errorf("operation failed: %w", mongo.ErrClientDisconnected)
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorInternal, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMongoDB,
		Code:   "CLIENT_DISCONNECTED",
	}, errInfo, "Unexpected error info")
}

func TestYugabyteDBSnapshotExportDisabledShouldBeSnapshotExportDisabled(t *testing.T) {
	err := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.SyntaxError,
		Message:  "cannot export or import snapshot when ysql_enable_pg_export_snapshot is disabled.",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to set transaction snapshot: %w", err))
	assert.Equal(t, ErrorNotifySnapshotExportDisabled, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.SyntaxError,
	}, errInfo)
}

func TestAuroraFailoverRONodeShouldBeAuroraFailover(t *testing.T) {
	pgErr := &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.ObjectNotInPrerequisiteState,
		Message:  "replication slots cannot be used on RO (Read Only) node",
	}
	err := fmt.Errorf("error starting replication at startLsn - 327224340680633: %w", pgErr)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed in pull records when: %w", err))
	assert.Equal(t, ErrorNotifyAuroraFailover, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourcePostgres,
		Code:   pgerrcode.ObjectNotInPrerequisiteState,
	}, errInfo)
}

func TestClickHouseStdExceptionObjectStorageIOErrorShouldBeRecoverable(t *testing.T) {
	err := &clickhouse.Exception{
		Code: int32(chproto.ErrStdException),
		//nolint:lll
		Message: `std::__1::ios_base::failure: ios_base::clear: unspecified iostream_category error: while reading path/to/file.000000.avro: While executing ReadFromObjectStorage`,
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewClickHouseQRepSyncError(fmt.Errorf("failed to sync records: %w", err), "tbl", "db"))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   strconv.Itoa(int(chproto.ErrStdException)),
	}, errInfo)
}

func TestMySQLGeometryLinearRingNotClosedShouldBeUnsupportedDatatype(t *testing.T) {
	geosErr := fmt.Errorf("IllegalArgumentException: Points of LinearRing do not form a closed linestring")
	wrapped := fmt.Errorf("mysql error: %w", exceptions.NewMySQLGeometryParseError(geosErr))
	errorClass, errInfo := GetErrorClass(t.Context(), wrapped)
	assert.Equal(t, ErrorUnsupportedDatatype, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_GEOMETRY_LINEAR_RING_NOT_CLOSED",
	}, errInfo)

	executeErrWrapper := exceptions.NewMySQLExecuteError(wrapped)
	errorClass, errInfo = GetErrorClass(t.Context(), executeErrWrapper)
	assert.Equal(t, ErrorUnsupportedDatatype, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_GEOMETRY_LINEAR_RING_NOT_CLOSED",
	}, errInfo)
}

func TestMySQLGeometryParseErrorUnknownShouldFallThrough(t *testing.T) {
	geosErr := fmt.Errorf("ParseException: Unknown WKB type 99")
	wrapped := fmt.Errorf("mysql error: %w", exceptions.NewMySQLGeometryParseError(geosErr))
	errorClass, errInfo := GetErrorClass(t.Context(), wrapped)
	assert.Equal(t, ErrorOther, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "UNKNOWN",
	}, errInfo)
}

func TestBigQueryAuthAndAccessErrorsShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	for _, code := range []int{401, 403, 404} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()

			apiErr := &googleapi.Error{Code: code, Message: "boom"}
			err := exceptions.NewBigQueryError(apiErr)
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to access staging bucket: %w", err))
			assert.Equal(t, ErrorNotifyConnectivity, errorClass)
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceBigQuery,
				Code:   strconv.Itoa(code),
			}, errInfo)
		})
	}
}

func TestBigQueryMissingWatermarkColumnShouldNotifyUser(t *testing.T) {
	t.Parallel()

	err := exceptions.NewBigQueryWatermarkColumnMissingError(
		&googleapi.Error{Code: 400, Message: "Unrecognized name: updated_at at [1:8]"},
		"dataset.events",
		"updated_at",
	)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to pull table records: %w", err))
	assert.Equal(t, ErrorUnsupportedSchemaChange, errorClass)
	assert.Equal(t, NotifyUser, errorClass.ErrorAction())
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "MISSING_WATERMARK_COLUMN",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable:  "dataset.events",
			ErrorAttributeKeyColumn: "updated_at",
		},
	}, errInfo)
}

func TestBigQueryChangeHistoryBeforeTimeTravelShouldNotifyTimeTravelExceeded(t *testing.T) {
	t.Parallel()

	apiErr := &googleapi.Error{
		Code: 400,
		Message: "The change history start time is before allowed time travel interval ... " +
			"Start time: 2026-10-02T23:40:57.139692Z.",
	}
	err := fmt.Errorf("failed to run APPENDS query for table biglake_sc.ga4_events_hot: %w",
		exceptions.NewBigQueryError(apiErr))
	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorNotifyBigQueryTimeTravelExceeded, errorClass)
	assert.Equal(t, NotifyUser, errorClass.ErrorAction())
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "CHANGE_HISTORY_BEFORE_TIME_TRAVEL",
	}, errInfo)
}

// Mirrors the cloud.google.com/go/storage wrapping of 404 from `formatBucketError`:
//
//	return fmt.Errorf("%w: %w", ErrBucketNotExist, err)
//
// `it.Next()` on a missing staging bucket surfaces this exact shape at
// connectors/bigquery/source.go:59 (then wrapped in BigQueryError there).
func TestBigQueryGCSBucketNotExistShouldBeConnectivity(t *testing.T) {
	t.Parallel()

	apiErr := &googleapi.Error{Code: 404, Message: "Not Found"}
	storageWrapped := fmt.Errorf("%w: %w", storage.ErrBucketNotExist, apiErr)
	err := exceptions.NewBigQueryError(storageWrapped)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to access staging bucket: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "404",
	}, errInfo)
}

func TestGCSTransientErrorsShouldBeRecoverable(t *testing.T) {
	apiErr := &googleapi.Error{
		Code:    503,
		Message: "We encountered an internal error. Please try again.",
		Errors:  []googleapi.ErrorItem{{Reason: "backendError"}},
	}
	err := exceptions.NewGCSError(fmt.Errorf("failed to finalize GCS upload for a.avro: %w", apiErr))
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf(
		"failed to push records: failed to upload to staging: %w", err,
	))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceGCS,
		Code:   strconv.Itoa(503),
	}, errInfo)
}

func TestGCSUploadHTTP2ConnectionLostShouldBeRecoverable(t *testing.T) {
	t.Parallel()

	key := "clickpipes-svc-ccb33053-eb59-403c-924f-a2374632f8f3/mirror_5b2e0f87__3057__4542__b092__5574e781ecb7/" +
		"mirror_5b2e0f87__3057__4542__b092__5574e781ecb7/t7o0Jf93kvjVS8J6_23855.avro"
	transportErr := &url.Error{
		Op: "Post",
		URL: "https://storage.googleapis.com/upload/storage/v1/b/maddle-unwaked-highroad/o?alt=json&name=" +
			"clickpipes-svc-ccb33053-eb59-403c-924f-a2374632f8f3%2Fmirror_5b2e0f87__3057__4542__b092__5574e781ecb7%2F" +
			"mirror_5b2e0f87__3057__4542__b092__5574e781ecb7%2Ft7o0Jf93kvjVS8J6_23855.avro" +
			"&prettyPrint=false&projection=full&uploadType=multipart",
		Err: errors.New("http2: client connection lost"),
	}
	err := exceptions.NewGCSError(fmt.Errorf("failed to finalize GCS upload for %s: %w", key, transportErr))
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf(
		"failed to push records: failed to upload to staging: %w", err,
	))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceGCS,
		Code:   "CONNECTION_LOST",
	}, errInfo)
}

func TestGCSAuthErrorClassification(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		expectedClass ErrorClass
		code          int
	}{
		{code: 502, expectedClass: ErrorRetryRecoverable},
		{code: 504, expectedClass: ErrorRetryRecoverable},
		{code: 429, expectedClass: ErrorRetryRecoverable},
		{code: 401, expectedClass: ErrorOther},
	} {
		t.Run(strconv.Itoa(tc.code), func(t *testing.T) {
			t.Parallel()

			authErr := &auth.Error{Response: &http.Response{StatusCode: tc.code}}
			err := exceptions.NewGCSError(fmt.Errorf("failed to generate downscoped token: %w",
				fmt.Errorf("downscope: unable to obtain root token: %w", authErr)))
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed to get headers: %w", err))
			assert.Equal(t, tc.expectedClass, errorClass)
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceGCS,
				Code:   "AUTH_" + strconv.Itoa(tc.code),
			}, errInfo)
		})
	}
}

func TestBigQueryAuthErrorClassification(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		expectedClass ErrorClass
		code          int
	}{
		{code: 503, expectedClass: ErrorRetryRecoverable},
		{code: 401, expectedClass: ErrorNotifyConnectivity},
		{code: 403, expectedClass: ErrorNotifyConnectivity},
		{code: 400, expectedClass: ErrorOther},
	} {
		t.Run(strconv.Itoa(tc.code), func(t *testing.T) {
			t.Parallel()

			authErr := &auth.Error{Response: &http.Response{StatusCode: tc.code}}
			err := exceptions.NewBigQueryError(fmt.Errorf("Post \"https://bigquery.googleapis.com\": %w", authErr))
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("export job failed: %w", err))
			assert.Equal(t, tc.expectedClass, errorClass)
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceBigQuery,
				Code:   "AUTH_" + strconv.Itoa(tc.code),
			}, errInfo)
		})
	}
}

func TestBigQueryUnclassifiedCodeShouldBeOther(t *testing.T) {
	t.Parallel()

	apiErr := &googleapi.Error{Code: 409, Message: "conflict"}
	err := exceptions.NewBigQueryError(apiErr)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("export job failed: %w", err))
	assert.Equal(t, ErrorOther, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "409",
	}, errInfo)
}

func TestBigQueryJobBackendErrorShouldBeRecoverable(t *testing.T) {
	t.Parallel()

	apiErr := &googleapi.Error{
		Code:    400,
		Message: "The job encountered an error during execution. Retrying the job may solve the problem.",
		Errors:  []googleapi.ErrorItem{{Reason: "jobBackendError"}},
	}
	err := exceptions.NewBigQueryError(apiErr)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf(
		"failed to run watermark query for table dataset.events: %w", err,
	))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "400(jobBackendError)",
	}, errInfo)
}

func TestBigQuery5xxShouldBeRecoverable(t *testing.T) {
	t.Parallel()

	for _, code := range []int{500, 502, 503, 504} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()

			err := exceptions.NewBigQueryError(&googleapi.Error{Code: code, Message: "server error"})
			errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("export job failed: %w", err))
			assert.Equal(t, ErrorRetryRecoverable, errorClass)
			assert.Equal(t, ErrorInfo{
				Source: ErrorSourceBigQuery,
				Code:   strconv.Itoa(code),
			}, errInfo)
		})
	}
}

func TestBigQueryInternalErrorReasonShouldBeRecoverable(t *testing.T) {
	t.Parallel()

	apiErr := &googleapi.Error{Code: 400, Errors: []googleapi.ErrorItem{{Reason: "internalError"}}}
	errorClass, _ := GetErrorClass(t.Context(), fmt.Errorf("query failed: %w", exceptions.NewBigQueryError(apiErr)))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
}

func TestBigQueryJobErrorBackendReasonShouldBeRecoverable(t *testing.T) {
	t.Parallel()

	jobErr := &bigquery.Error{Reason: "backendError", Message: "transient"}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("query failed: %w", exceptions.NewBigQueryError(jobErr)))
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "backendError",
	}, errInfo)
}

func TestBigQueryErrorWithoutGoogleAPIShouldBeOther(t *testing.T) {
	t.Parallel()

	err := exceptions.NewBigQueryError(fmt.Errorf("opaque failure"))
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("bq op failed: %w", err))
	assert.Equal(t, ErrorOther, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "UNKNOWN",
	}, errInfo)
}

// bigquery.Error (with a Reason like "invalidQuery", "accessDenied") is what
// surfaces from job-level failures e.g. status.Err() on Job.Wait. We surface
// the Reason as the code for diagnostic clarity even though we don't classify
// individual Reasons yet.
func TestBigQueryJobErrorWithReasonShouldUseReasonAsCode(t *testing.T) {
	t.Parallel()

	jobErr := &bigquery.Error{Reason: "invalidQuery", Message: "bad SQL", Location: "query"}
	err := exceptions.NewBigQueryError(jobErr)
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("export job completed with error: %w", err))
	assert.Equal(t, ErrorOther, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceBigQuery,
		Code:   "invalidQuery",
	}, errInfo)
}

// Unwrapped *googleapi.Error from outside the BigQuery connector must NOT be
// attributed to BigQuery — only errors explicitly wrapped in BigQueryError are.
func TestUnwrappedGoogleAPIErrorShouldNotBeBigQuery(t *testing.T) {
	t.Parallel()

	apiErr := &googleapi.Error{Code: 403, Message: "forbidden"}
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("some other gcp call: %w", apiErr))
	assert.Equal(t, ErrorOther, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "UNKNOWN",
	}, errInfo)
}

func TestMySQLBinlogIncidentErrorShouldBeNotifyBinlogInvalid(t *testing.T) {
	t.Parallel()

	err := exceptions.NewMySQLBinlogIncidentError(1, "LOST_EVENTS")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("pulling records failed: %w", err))
	assert.Equal(t, ErrorNotifyBinlogInvalid, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "BINLOG_INCIDENT",
	}, errInfo)
}

func TestMySQLUnsupportedPartialRowEventShouldBeNotifyPartialRowEventUnsupported(t *testing.T) {
	t.Parallel()

	err := exceptions.NewMySQLUnsupportedPartialRowEventError(172, "e2e_test", "partial_rows")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("pulling records failed: %w", err))
	assert.Equal(t, ErrorNotifyBinlogPartialRowEventUnsupported, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_PARTIAL_ROW_EVENT",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "e2e_test.partial_rows",
		},
	}, errInfo)
}

func TestMySQLUnsupportedBinlogRowValueOptionsErrorShouldBeNotifyBinlogPartialJsonUnsupported(t *testing.T) {
	t.Parallel()

	err := exceptions.NewMySQLUnsupportedBinlogRowValueOptionsError("mydb", "mytable")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("pulling records failed: %w", err))
	assert.Equal(t, ErrorNotifyBinlogPartialJsonUnsupported, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_PARTIAL_JSON",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "mydb.mytable",
		},
	}, errInfo)
}

func TestMySQLUnsupportedCompressedColumnErrorShouldBeNotifyUser(t *testing.T) {
	t.Parallel()

	err := exceptions.NewMySQLUnsupportedCompressedColumnError("mydb", "mytable", []string{"v"})
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("pulling records failed: %w", err))
	assert.Equal(t, ErrorNotifyMySQLCompressedColumnUnsupported, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "UNSUPPORTED_COMPRESSED_COLUMN",
		AdditionalAttributes: map[AdditionalErrorAttributeKey]string{
			ErrorAttributeKeyTable: "mydb.mytable",
		},
	}, errInfo)
}

func TestMySQLStaleConnectionErrorShouldBeNotifyConnectivity(t *testing.T) {
	t.Parallel()

	err := exceptions.NewMySQLStaleConnectionError(3*time.Minute+943414*time.Nanosecond, time.Minute)
	require.Equal(t, "MySQL connection is stale: no events received in 3m0.000943414s (heartbeat=1m0s)", err.Error())

	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf("failed in pull records when: %w", err))
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "CONNECTION_STALE",
	}, errInfo, "Unexpected error info")
}

// The SyncFlow activity joins the pull error before returning it, so the wrapper must be traversed too.
func TestMySQLStaleConnectionErrorJoinedShouldBeNotifyConnectivity(t *testing.T) {
	t.Parallel()

	err := exceptions.NewMySQLStaleConnectionError(3*time.Minute+735889*time.Nanosecond, time.Minute)
	joined := errors.Join(fmt.Errorf("failed in pull records when: %w", err))

	errorClass, errInfo := GetErrorClass(t.Context(), joined)
	assert.Equal(t, ErrorNotifyConnectivity, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceMySQL,
		Code:   "CONNECTION_STALE",
	}, errInfo, "Unexpected error info")
}

func TestS3MultipartUploadContextCancellationShouldBeIgnored(t *testing.T) {
	t.Parallel()

	sdkErr := errors.New(
		"upload multipart failed, upload id: id, cause: failed to abort multipart upload " +
			"(operation error S3: AbortMultipartUpload, context canceled), " +
			"triggered after multipart upload failed: operation error S3: UploadPart, context canceled")
	errorClass, errInfo := GetErrorClass(t.Context(), fmt.Errorf(
		"failed to push records: failed to upload to staging: failed to upload file to S3: %w",
		errors.Join(sdkErr, context.Canceled)))
	assert.Equal(t, ErrorIgnoreContextCancelled, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceOther,
		Code:   "CONTEXT_CANCELLED",
	}, errInfo)
}

func TestS3InternalErrorShouldBeRecoverable(t *testing.T) {
	t.Parallel()

	respErr := &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInternalServerError}},
			Err:      &smithy.GenericAPIError{Code: "InternalError", Message: "We encountered an internal error. Please try again."},
		},
		RequestID: "ABC123",
	}
	sdkErr := &smithy.OperationError{
		ServiceID:     "S3",
		OperationName: "CompleteMultipartUpload",
		Err:           &retry.MaxAttemptsError{Attempt: 3, Err: respErr},
	}
	err := fmt.Errorf("failed to push records: failed to upload to staging: %w",
		exceptions.NewS3Error(fmt.Errorf("failed to upload file to S3: upload multipart failed, upload id: XXX, cause: %w", sdkErr)))

	errorClass, errInfo := GetErrorClass(t.Context(), err)
	assert.Equal(t, ErrorRetryRecoverable, errorClass)
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceS3,
		Code:   "500",
	}, errInfo)
}

func TestClickHouseFatalShutdownAbortShouldBeNotifyClickHouseError(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    236,
		Message: "The server is shutting down due to a fatal error",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		exceptions.NewNormalizationError(fmt.Errorf("failed to normalize records: %w", err)))
	assert.Equal(t, ErrorNotifyClickHouseError, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "236",
	}, errInfo, "Unexpected error info")
}

func TestClickHouseGenericAbortShouldBeInternalClickHouse(t *testing.T) {
	err := &clickhouse.Exception{
		Code:    236,
		Message: "Query was cancelled",
	}
	errorClass, errInfo := GetErrorClass(t.Context(),
		fmt.Errorf("failed to push records: %w", err))
	assert.Equal(t, ErrorInternalClickHouse, errorClass, "Unexpected error class")
	assert.Equal(t, ErrorInfo{
		Source: ErrorSourceClickHouse,
		Code:   "236",
	}, errInfo, "Unexpected error info")
}
