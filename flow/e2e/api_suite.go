package e2e

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	clickhouse_driver "github.com/ClickHouse/clickhouse-go/v2"
	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	tp "github.com/Shopify/toxiproxy/v2/client"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	connclickhouse "github.com/PeerDB-io/peerdb/flow/connectors/clickhouse"
	connmongo "github.com/PeerDB-io/peerdb/flow/connectors/mongo"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/e2eshared"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	mysql_validation "github.com/PeerDB-io/peerdb/flow/pkg/mysql"
	pconv "github.com/PeerDB-io/peerdb/flow/proto_conversions"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

type APITestSuite struct {
	protos.FlowServiceClient
	t       *testing.T
	pg      *PostgresSource
	catalog shared.CatalogPool
	source  SuiteSource
	suffix  string
	ch      ClickHouseSuite
}

func (s APITestSuite) Teardown(ctx context.Context) {
	if s.pg != nil {
		s.pg.Teardown(s.t, ctx, s.suffix)
	}
}

func (s APITestSuite) T() *testing.T {
	return s.t
}

func (s APITestSuite) Suffix() string {
	return s.suffix
}

func (s APITestSuite) Source() SuiteSource {
	return s.source
}

func (s APITestSuite) Connector() *connpostgres.PostgresConnector {
	if s.pg == nil {
		return nil
	}
	return s.pg.PostgresConnector
}

func (s APITestSuite) DestinationTable(table string) string {
	return table
}

// checkMetadataLastSyncStateValues checks the values of sync_batch_id and normalize_batch_id
// in the metadata_last_sync_state table
func (s APITestSuite) checkMetadataLastSyncStateValues(
	env WorkflowRun,
	flowConnConfig *protos.FlowConnectionConfigs,
	reason string,
	expectedSyncBatchId int64, //nolint:unparam
	expectedNormalizeBatchId int64, //nolint:unparam
) {
	EnvWaitFor(s.t, env, 5*time.Minute, "sync flow check: "+reason, func() bool {
		var syncBatchID pgtype.Int8
		queryErr := s.catalog.QueryRow(
			s.t.Context(),
			"select sync_batch_id from metadata_last_sync_state where job_name = $1",
			flowConnConfig.FlowJobName,
		).Scan(&syncBatchID)
		if queryErr != nil {
			return false
		}
		return syncBatchID.Valid && (syncBatchID.Int64 == expectedSyncBatchId)
	})

	EnvWaitFor(s.t, env, 5*time.Minute, "normalize flow check: "+reason, func() bool {
		var normalizeBatchID pgtype.Int8
		queryErr := s.catalog.QueryRow(
			s.t.Context(),
			"select normalize_batch_id from metadata_last_sync_state where job_name = $1",
			flowConnConfig.FlowJobName,
		).Scan(&normalizeBatchID)
		if queryErr != nil {
			return false
		}
		return normalizeBatchID.Valid && (normalizeBatchID.Int64 == expectedNormalizeBatchId)
	})
}

func (s APITestSuite) waitForActiveSlotForPostgresMirror(env WorkflowRun, mirrorName string) {
	slotName := connpostgres.GetDefaultSlotName(mirrorName)
	EnvWaitFor(s.t, env, 3*time.Minute, "waiting for replication to become active", func() bool {
		var active pgtype.Bool
		err := s.pg.PostgresConnector.Conn().QueryRow(s.t.Context(),
			`SELECT active FROM pg_replication_slots WHERE slot_name = $1`, slotName).Scan(&active)
		if err != nil {
			return false
		}
		return active.Valid && active.Bool
	})
}

func (s APITestSuite) loadConfigFromCatalog(
	ctx context.Context,
	flowName string,
) (*protos.FlowConnectionConfigs, error) {
	var configBytes sql.RawBytes
	if err := s.catalog.QueryRow(ctx,
		"SELECT config_proto FROM flows WHERE name = $1", flowName,
	).Scan(&configBytes); err != nil {
		return nil, err
	}

	var config protos.FlowConnectionConfigs
	return &config, proto.Unmarshal(configBytes, &config)
}

// checkCatalogTableMapping checks the table mappings in the catalog for a given flow
func (s APITestSuite) checkCatalogTableMapping(
	ctx context.Context,
	flowName string,
	expectedSourceTableNames []string,
) (bool, error) {
	config, err := s.loadConfigFromCatalog(ctx, flowName)
	if err != nil {
		return false, fmt.Errorf("failed to load config from catalog: %w", err)
	}

	if len(config.TableMappings) != len(expectedSourceTableNames) {
		return false, fmt.Errorf("expected %d table mappings, got %d", len(expectedSourceTableNames), len(config.TableMappings))
	}
	sourceTableNames := make([]string, len(config.TableMappings))
	for i, tableMapping := range config.TableMappings {
		sourceTableNames[i] = tableMapping.SourceTableIdentifier
	}

	if len(sourceTableNames) != len(expectedSourceTableNames) {
		return false, fmt.Errorf("expected %d source table names, got %d", len(expectedSourceTableNames), len(sourceTableNames))
	}

	for _, expectedName := range expectedSourceTableNames {
		if !slices.Contains(sourceTableNames, expectedName) {
			return false, fmt.Errorf("expected source table name %s not found in %v", expectedName, sourceTableNames)
		}
	}
	return true, nil
}

func (s APITestSuite) waitForFlowDropped(env WorkflowRun, flowJobName string) {
	s.t.Helper()

	EnvWaitFor(s.t, env, 3*time.Minute, "wait for flow dropped", func() bool {
		var workflowID string
		err := s.catalog.QueryRow(
			s.t.Context(), "select workflow_id from flows where name = $1", flowJobName,
		).Scan(&workflowID)
		return errors.Is(err, pgx.ErrNoRows)
	})
}

func (s APITestSuite) waitForDestinationRowCount(env WorkflowRun, dstTable string, expected int64) {
	s.t.Helper()

	EnvWaitFor(s.t, env, 3*time.Minute, fmt.Sprintf("wait for %d rows in %s", expected, dstTable), func() bool {
		var count int64
		if err := s.pg.Conn().QueryRow(
			s.t.Context(), "SELECT COUNT(*) FROM "+dstTable,
		).Scan(&count); err != nil {
			s.t.Log(err)
			return false
		}
		return count == expected
	})
}

func RunApiSuite[TSource SuiteSource](
	t *testing.T,
	setup func(*testing.T, string) (TSource, error),
) {
	t.Helper()
	e2eshared.RunSuite(t, func(t *testing.T) APITestSuite {
		t.Helper()

		suffix := "api_" + strings.ToLower(common.RandomString(8))
		var pg *PostgresSource
		var zero TSource
		if _, isPg := any(zero).(*PostgresSource); isPg {
			var err error
			pg, err = SetupPostgres(t, suffix)
			require.NoError(t, err)
		}
		source, err := setup(t, suffix)
		require.NoError(t, err)
		client, err := NewApiClient()
		require.NoError(t, err)
		catalog, err := internal.GetCatalogConnectionPoolFromEnv(t.Context())
		require.NoError(t, err)
		return APITestSuite{
			FlowServiceClient: client,
			t:                 t,
			pg:                pg,
			catalog:           catalog,
			source:            source,
			ch: SetupClickHouseSuite(t, false, func(*testing.T) (TSource, string, error) {
				return source, suffix, nil
			})(t),
			suffix: suffix,
		}
	})
}

func (s APITestSuite) TestGetVersion() {
	response, err := s.GetVersion(s.t.Context(), &protos.PeerDBVersionRequest{})
	require.NoError(s.t, err)
	require.Equal(s.t, internal.PeerDBVersionShaShort(), response.Version)
}

func (s APITestSuite) TestPostgresValidation_WrongPassword() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("validates the ancillary Postgres peer, only started for Postgres sources")
	}
	config := internal.GetAncillaryPostgresConfigFromEnv()
	config.Password = "wrong"
	_, err := s.ValidatePeer(s.t.Context(), &protos.ValidatePeerRequest{
		Peer: &protos.Peer{
			Name:   "testfail",
			Type:   protos.DBType_POSTGRES,
			Config: &protos.Peer_PostgresConfig{PostgresConfig: config},
		},
	})
	require.Error(s.t, err)
	grpcStatus, ok := status.FromError(err)
	require.True(s.t, ok, "expected error to be gRPC status")
	require.Equal(s.t, codes.FailedPrecondition, grpcStatus.Code())
}

func (s APITestSuite) TestPostgresValidation_Pass() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("validates the ancillary Postgres peer, only started for Postgres sources")
	}
	config := internal.GetAncillaryPostgresConfigFromEnv()
	response, err := s.ValidatePeer(s.t.Context(), &protos.ValidatePeerRequest{
		Peer: &protos.Peer{
			Name:   "testfail",
			Type:   protos.DBType_POSTGRES,
			Config: &protos.Peer_PostgresConfig{PostgresConfig: config},
		},
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)
	require.Equal(s.t, protos.ValidatePeerStatus_VALID, response.Status)
}

func (s APITestSuite) TestClickHouseMirrorValidation_Pass() {
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "valid"))))
	case *MongoSource:
		require.NoError(s.t, s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).CreateCollection(s.t.Context(), "valid"))
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "ch_validation_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "valid"): "valid"},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)
}

// TestValidateCDCMirror_ServerIDPeerReuse verifies that validating a CDC mirror whose MySQL source
// peer pins a fixed server_id is rejected when that peer already backs another streaming CDC mirror.
func (s APITestSuite) TestValidateCDCMirror_ServerIDPeerReuse() {
	mySource, ok := s.source.(*MySqlSource)
	if !ok {
		s.t.Skip("server_id peer-reuse validation is MySQL-specific")
	}
	ctx := s.t.Context()

	// Source table backing the existing mirror.
	require.NoError(s.t, s.source.Exec(ctx,
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "serverid_reuse"))))

	// A MySQL source peer that pins a fixed server_id. It clones the suite's MySQL config, so it
	// points at the same (reachable) instance.
	serverID := uint32(4224)
	pinnedConfig := proto.CloneOf(mySource.Config)
	pinnedConfig.ServerId = &serverID
	peerName := "serverid_reuse_" + s.suffix
	_, err := s.CreatePeer(ctx, &protos.CreatePeerRequest{
		Peer: &protos.Peer{
			Name:   peerName,
			Type:   protos.DBType_MYSQL,
			Config: &protos.Peer_MysqlConfig{MysqlConfig: pinnedConfig},
		},
	})
	require.NoError(s.t, err)

	// An existing streaming CDC mirror that already uses the pinned-server_id peer as its source.
	existingGen := FlowConnectionGenerationConfig{
		FlowJobName:      "serverid_reuse_existing_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "serverid_reuse"): "serverid_reuse"},
		Destination:      s.ch.Peer().Name,
	}
	existingCfg := existingGen.GenerateFlowConnectionConfigs(s)
	existingCfg.SourceName = peerName
	existingCfg.DoInitialSnapshot = true
	createResp, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: existingCfg})
	require.NoError(s.t, err)
	require.NotNil(s.t, createResp)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(ctx, s.catalog, tc, existingCfg.FlowJobName)
	require.NoError(s.t, err)

	// Validating a second CDC mirror on the same pinned-server_id peer must be rejected.
	newGen := FlowConnectionGenerationConfig{
		FlowJobName:      "serverid_reuse_new_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "serverid_reuse"): "serverid_reuse"},
		Destination:      s.ch.Peer().Name,
	}
	newCfg := newGen.GenerateFlowConnectionConfigs(s)
	newCfg.SourceName = peerName
	newCfg.DoInitialSnapshot = true

	res, err := s.ValidateCDCMirror(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: newCfg})
	require.Nil(s.t, res)
	require.Error(s.t, err)
	st, ok := status.FromError(err)
	require.True(s.t, ok)
	require.Equal(s.t, codes.FailedPrecondition, st.Code())
	require.Contains(s.t, st.Message(), "cannot be shared across mirrors")

	// Tear down via gRPC: drop the mirror, then the now-unreferenced peer.
	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        existingCfg.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, existingCfg.FlowJobName)

	_, err = s.DropPeer(ctx, &protos.DropPeerRequest{PeerName: peerName})
	require.NoError(s.t, err)
}

func (s APITestSuite) TestClickHouseMirrorValidation_NoPrimaryKey() {
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int, val text)", AttachSchema(s, "no_pkey"))))
	case *MongoSource:
		s.t.Skip("MongoDB always has _id as primary key")
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	chVersion, err := s.ch.connector.GetVersion(s.t.Context())
	require.NoError(s.t, err)
	isAtLeast25_12 := chproto.CheckMinVersion(
		chproto.Version{Major: 25, Minor: 12, Patch: 0}, chproto.ParseVersion(chVersion))

	srcTable := AttachSchema(s, "no_pkey")

	tests := []struct {
		name      string
		dstTable  string
		engine    protos.TableEngine
		expectErr bool
	}{
		{
			name:      "ReplacingMergeTree rejects empty ordering on 25.12+",
			dstTable:  "no_pkey_rmt",
			engine:    protos.TableEngine_CH_ENGINE_REPLACING_MERGE_TREE,
			expectErr: isAtLeast25_12,
		},
		{
			name:     "MergeTree engine allows empty ordering",
			dstTable: "no_pkey_mt",
			engine:   protos.TableEngine_CH_ENGINE_MERGE_TREE,
		},
		{
			name:     "Null engine allows empty ordering",
			dstTable: "no_pkey_null",
			engine:   protos.TableEngine_CH_ENGINE_NULL,
		},
	}

	for _, tc := range tests {
		s.t.Run(tc.name, func(t *testing.T) {
			connectionGen := FlowConnectionGenerationConfig{
				FlowJobName: "ch_no_pkey_" + tc.dstTable + "_" + s.suffix,
				TableMappings: []*protos.TableMapping{{
					SourceTableIdentifier:      srcTable,
					DestinationTableIdentifier: tc.dstTable,
					Engine:                     tc.engine,
				}},
				Destination: s.ch.Peer().Name,
			}
			flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
			flowConnConfig.DoInitialSnapshot = true

			response, err := s.ValidateCDCMirror(t.Context(),
				&protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
			if tc.expectErr {
				require.Error(t, err)
				require.Nil(t, response)
				st, ok := status.FromError(err)
				require.True(t, ok)
				require.Equal(t, codes.FailedPrecondition, st.Code())
				require.Contains(t, st.Message(), "empty sort key is not supported")
			} else {
				require.NoError(t, err)
				require.NotNil(t, response)
			}
		})
	}
}

func (s APITestSuite) TestClickHouseMirrorValidation_NoPrimaryKey_ReplicaIdentityFull() {
	switch s.source.(type) {
	case *PostgresSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf(`CREATE TABLE %s(id int, val text);
				ALTER TABLE %[1]s REPLICA IDENTITY FULL`, AttachSchema(s, "no_pkey_rif"))))
	default:
		s.t.Skip("replica identity full only applies to Postgres")
	}

	srcTable := AttachSchema(s, "no_pkey_rif")

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "ch_no_pkey_rif_" + s.suffix,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcTable,
			DestinationTableIdentifier: "no_pkey_rif",
			Engine:                     protos.TableEngine_CH_ENGINE_REPLACING_MERGE_TREE,
		}},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	response, err := s.ValidateCDCMirror(s.t.Context(),
		&protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)
}

func (s APITestSuite) TestMirrorValidation_InvalidTableMappings() {
	tests := []struct {
		name                       string
		sourceTableIdentifier      string
		destinationTableIdentifier string
	}{
		{
			name:                  "empty source (dot only)",
			sourceTableIdentifier: ".",
		},
		{
			name:                       "empty source schema",
			sourceTableIdentifier:      ".table",
			destinationTableIdentifier: "valid_dest",
		},
		{
			name:                       "empty source table",
			sourceTableIdentifier:      "schema.",
			destinationTableIdentifier: "valid_dest",
		},
		{
			name:                       "empty destination",
			sourceTableIdentifier:      "public.valid_src",
			destinationTableIdentifier: "",
		},
	}

	for _, tc := range tests {
		s.t.Run(tc.name, func(t *testing.T) {
			flowConnConfig := &protos.FlowConnectionConfigs{
				FlowJobName:     "invalid_mapping_test_" + s.suffix,
				SourceName:      s.source.GeneratePeer(t).Name,
				DestinationName: s.ch.Peer().Name,
				TableMappings: []*protos.TableMapping{
					{
						SourceTableIdentifier:      tc.sourceTableIdentifier,
						DestinationTableIdentifier: tc.destinationTableIdentifier,
					},
				},
				DoInitialSnapshot: true,
			}

			response, err := s.ValidateCDCMirror(t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
			require.Error(t, err, "expected validation to fail for %s", tc.name)
			require.Nil(t, response)

			st, ok := status.FromError(err)
			require.True(t, ok, "expected gRPC status error")
			require.Equal(t, codes.FailedPrecondition, st.Code(), "expected FailedPrecondition error code")
		})
	}
}

// This is the canonical test that source validation is wired up.
// Specific validaton tests go as integration tests in connectors or flow/pkg.
func (s APITestSuite) TestMirrorValidation_MissingSourceTable() {
	tableNames := []string{"missing_src_create_a", "missing_src_create_b"}
	tableNameMapping := make(map[string]string, len(tableNames))
	for _, tn := range tableNames {
		tableNameMapping[AttachSchema(s, tn)] = tn
	}
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "missing_source_table_" + s.suffix,
		TableNameMapping: tableNameMapping,
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	_, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.t, err)
	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error, got %T: %v", err, err)
	require.Equal(s.t, codes.FailedPrecondition, st.Code(), "expected FailedPrecondition, got %s", st.Code())
	require.Contains(s.t, st.Message(), "source tables do not exist")
	for _, tn := range tableNames {
		require.Contains(s.t, st.Message(), fmt.Sprintf("%s.%s", Schema(s), tn))
	}

	// creating the mirror has to refuse for the same reason
	_, err = s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.t, err)
	require.Contains(s.t, err.Error(), "source tables do not exist")
	for _, tn := range tableNames {
		require.Contains(s.t, err.Error(), fmt.Sprintf("%s.%s", Schema(s), tn))
	}
}

func (s APITestSuite) TestPostgresDestinationValidation_MissingColumns() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	// Create source table with multiple columns
	srcTableName := AttachSchema(s, "validation_src")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text, col2 int, col3 timestamp)", srcTableName)))

	// Create destination table with missing columns (only id and col1)
	dstTableName := AttachSchema(s, "validation_dst")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text)", dstTableName))
	require.NoError(s.t, err)

	// Test validation should fail because col2 and col3 are missing from destination
	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_fail_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.t, err, "expected validation to fail due to missing columns")
	require.Nil(s.t, response)

	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error")
	require.Equal(s.t, codes.FailedPrecondition, st.Code(), "expected FailedPrecondition error code")
	require.Contains(s.t, st.Message(), "not found in destination table")
}

func (s APITestSuite) TestPostgresDestinationValidation_ExtraColumnsOk() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	// Create source table with two columns
	srcTableName := AttachSchema(s, "validation_src_extra")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text)", srcTableName)))

	// Create destination table with extra columns (should be fine)
	dstTableName := AttachSchema(s, "validation_dst_extra")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text, col2 int, col3 timestamp)", dstTableName))
	require.NoError(s.t, err)

	// Test validation should succeed
	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_pass_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err, "validation should succeed when destination has extra columns")
	require.NotNil(s.t, response)
}

func (s APITestSuite) TestPostgresDestinationValidation_WithExcludedColumns() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	// Create source table with multiple columns
	srcTableName := AttachSchema(s, "validation_src_exclude")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text, excluded_col int)", srcTableName)))

	// Create destination table without the excluded column (should be fine)
	dstTableName := AttachSchema(s, "validation_dst_exclude")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text)", dstTableName))
	require.NoError(s.t, err)

	// Test validation should succeed because excluded_col is excluded
	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_exclude_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
				Exclude:                    []string{"excluded_col"},
			},
		},
		DoInitialSnapshot: true,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err, "validation should succeed when excluded columns are not in destination")
	require.NotNil(s.t, response)
}

func (s APITestSuite) postgresDestinationValidationNonEmptyTable(doInitialSnapshot bool) {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	suffix := "nosnap"
	if doInitialSnapshot {
		suffix = "snap"
	}

	srcTableName := AttachSchema(s, "validation_src_nonempty_"+suffix)
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text)", srcTableName)))

	dstTableName := AttachSchema(s, "validation_dst_nonempty_"+suffix)
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, col1 text)", dstTableName))
	require.NoError(s.t, err)

	// Insert a row into the destination table so it's non-empty
	_, err = s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, col1) VALUES (1, 'existing')", dstTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_nonempty_" + suffix + "_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: doInitialSnapshot,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	if doInitialSnapshot {
		require.Error(s.t, err, "expected validation to fail when destination table has existing rows")
		require.Nil(s.t, response)

		st, ok := status.FromError(err)
		require.True(s.t, ok, "expected gRPC status error")
		require.Equal(s.t, codes.FailedPrecondition, st.Code())
		require.Contains(s.t, st.Message(), "already has existing rows")
	} else {
		require.NoError(s.t, err, "validation should pass when DoInitialSnapshot is false even with non-empty destination")
		require.NotNil(s.t, response)
	}
}

func (s APITestSuite) TestPostgresDestinationValidation_NonEmptyTableBlocksSnapshot() {
	s.postgresDestinationValidationNonEmptyTable(true)
}

func (s APITestSuite) TestPostgresDestinationValidation_NonEmptyTableAllowedWithoutSnapshot() {
	s.postgresDestinationValidationNonEmptyTable(false)
}

func (s APITestSuite) TestPostgresDestinationValidation_MissingSchema() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTableName := AttachSchema(s, "validation_src_noschema")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", srcTableName)))

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_noschema_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: "nonexistent_schema_" + s.suffix + ".some_table",
			},
		},
		DoInitialSnapshot: true,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.t, err, "expected validation to fail when destination schema does not exist")
	require.Nil(s.t, response)

	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error")
	require.Equal(s.t, codes.FailedPrecondition, st.Code())
	require.Contains(s.t, st.Message(), "does not exist on destination")
}

func (s APITestSuite) TestPostgresDestinationValidation_NumericPrecisionMismatch() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTableName := AttachSchema(s, "validation_src_numericmismatch")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, amount numeric(10,2))", srcTableName)))

	dstTableName := AttachSchema(s, "validation_dst_numericmismatch")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		// destination is narrower on both axes — should be rejected
		fmt.Sprintf("CREATE TABLE %s(id int primary key, amount numeric(5,1))", dstTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_numericmismatch_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.t, err, "expected validation to fail: destination numeric is narrower than source")
	require.Nil(s.t, response)

	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error")
	require.Equal(s.t, codes.FailedPrecondition, st.Code())
	require.Contains(s.t, st.Message(), "numeric")
}

func (s APITestSuite) TestPostgresDestinationValidation_NumericSuperset() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTableName := AttachSchema(s, "validation_src_numericsuperset")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, amount numeric(5,2))", srcTableName)))

	dstTableName := AttachSchema(s, "validation_dst_numericsuperset")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		// destination has wider precision and scale — superset
		fmt.Sprintf("CREATE TABLE %s(id int primary key, amount numeric(10,4))", dstTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_numericsuperset_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err, "wider destination numeric should be accepted as superset")
	require.NotNil(s.t, response)
}

func (s APITestSuite) TestPostgresDestinationValidation_UnboundedNumeric() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTableName := AttachSchema(s, "validation_src_unboundednumeric")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		// unbounded numeric on source
		fmt.Sprintf("CREATE TABLE %s(id int primary key, amount numeric)", srcTableName)))

	dstTableName := AttachSchema(s, "validation_dst_unboundednumeric")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		// constrained destination — allowed because source is unbounded
		fmt.Sprintf("CREATE TABLE %s(id int primary key, amount numeric(20,4))", dstTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_unboundednumeric_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err, "unbounded source numeric into constrained destination should be accepted")
	require.NotNil(s.t, response)
}

func (s APITestSuite) TestPostgresDestinationValidation_TypeCompatible() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTableName := AttachSchema(s, "validation_src_typecompat")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		// mixed-case column name, int2 source, varchar(50) source
		fmt.Sprintf(`CREATE TABLE %s("MyId" int primary key, score int2, label varchar(50))`, srcTableName)))

	dstTableName := AttachSchema(s, "validation_dst_typecompat")
	_, err := s.pg.Conn().Exec(s.t.Context(),
		// int4 wider than int2 (integer promotion), text superset of varchar, mixed-case preserved
		fmt.Sprintf(`CREATE TABLE %s("MyId" int primary key, score int4, label text)`, dstTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_typecompat_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err, "integer promotion and varchar→text with mixed-case column names should be accepted")
	require.NotNil(s.t, response)
}

func (s APITestSuite) TestPostgresDestinationValidation_UserDefinedTypeMatch() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	schema := Schema(s)
	enumDDL := fmt.Sprintf("CREATE TYPE %s.emotion AS ENUM ('happy', 'sad', 'neutral')", schema)
	_, err := s.pg.Conn().Exec(s.t.Context(), enumDDL)
	require.NoError(s.t, err)

	srcTableName := AttachSchema(s, "validation_src_udt")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, feeling %s.emotion)", srcTableName, schema)))

	dstTableName := AttachSchema(s, "validation_dst_udt")
	_, err = s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, feeling %s.emotion)", dstTableName, schema))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_udt_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err, "matching user-defined enum type should be accepted")
	require.NotNil(s.t, response)
}

func (s APITestSuite) TestPostgresDestinationValidation_UserDefinedTypeMismatch() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	schema := Schema(s)
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TYPE %s.status AS ENUM ('active', 'inactive')", schema))
	require.NoError(s.t, err)

	srcTableName := AttachSchema(s, "validation_src_udtmismatch")
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, state %s.status)", srcTableName, schema)))

	// Destination uses text instead of the enum — type mismatch
	dstTableName := AttachSchema(s, "validation_dst_udtmismatch")
	_, err = s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, state text)", dstTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     "postgres_dest_validation_udtmismatch_" + s.suffix,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
	}

	response, err := s.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.t, err, "expected validation to fail: enum source vs text destination")
	require.Nil(s.t, response)

	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error")
	require.Equal(s.t, codes.FailedPrecondition, st.Code())
	require.Contains(s.t, st.Message(), "does not match destination column")
}

func (s APITestSuite) TestSchemaEndpoints() {
	tableName := "listing"
	peer := s.source.GeneratePeer(s.t)
	peerInfo, err := s.GetPeerInfo(s.t.Context(), &protos.PeerInfoRequest{
		PeerName: peer.Name,
	})
	require.NoError(s.t, err)
	switch config := peerInfo.Peer.Config.(type) {
	case *protos.Peer_PostgresConfig:
		require.Equal(s.t, "********", config.PostgresConfig.Password)
		require.Equal(s.t, "********", config.PostgresConfig.ClientTls.Certificate)
		require.Equal(s.t, "********", config.PostgresConfig.ClientTls.PrivateKey)
	case *protos.Peer_MysqlConfig:
		require.Equal(s.t, "********", config.MysqlConfig.Password)
	case *protos.Peer_MongoConfig:
		require.Equal(s.t, "********", config.MongoConfig.Password)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown peer type %T", config))
	}

	peerType, err := s.GetPeerType(s.t.Context(), &protos.PeerInfoRequest{
		PeerName: peer.Name,
	})
	require.NoError(s.t, err)
	switch s.source.(type) {
	case *MySqlSource:
		require.Equal(s.t, "MYSQL", peerType.PeerType)
	case *PostgresSource:
		require.Equal(s.t, "POSTGRES", peerType.PeerType)
	case *MongoSource:
		require.Equal(s.t, "MONGO", peerType.PeerType)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
	case *MongoSource:
		require.NoError(s.t, s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).CreateCollection(s.t.Context(), tableName))
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	tablesInSchema, err := s.GetTablesInSchema(s.t.Context(), &protos.SchemaTablesRequest{
		PeerName:   peer.Name,
		SchemaName: Schema(s),
	})
	require.NoError(s.t, err)
	require.Len(s.t, tablesInSchema.Tables, 1)
	require.Equal(s.t, tableName, tablesInSchema.Tables[0].TableName)

	schemasResponse, err := s.GetSchemas(s.t.Context(), &protos.PostgresPeerActivityInfoRequest{
		PeerName: peer.Name,
	})
	require.NoError(s.t, err)
	require.Contains(s.t, schemasResponse.Schemas, "e2e_test_"+s.suffix)

	tablesResponse, err := s.GetAllTables(s.t.Context(), &protos.PostgresPeerActivityInfoRequest{
		PeerName: peer.Name,
	})
	require.NoError(s.t, err)
	require.Contains(s.t, tablesResponse.Tables, AttachSchema(s, tableName))

	switch source := s.source.(type) {
	case *PostgresSource:
		columns, err := s.GetColumns(s.t.Context(), &protos.TableColumnsRequest{
			PeerName:   peer.Name,
			SchemaName: Schema(s),
			TableName:  tableName,
		})
		require.NoError(s.t, err)
		require.Len(s.t, columns.Columns, 2)
		require.Equal(s.t, "id", columns.Columns[0].Name)
		require.True(s.t, columns.Columns[0].IsKey)
		require.Equal(s.t, "integer", columns.Columns[0].Type)
		require.Equal(s.t, "val", columns.Columns[1].Name)
		require.False(s.t, columns.Columns[1].IsKey)
		require.Equal(s.t, "text", columns.Columns[1].Type)
	case *MySqlSource:
		columns, err := s.GetColumns(s.t.Context(), &protos.TableColumnsRequest{
			PeerName:   peer.Name,
			SchemaName: Schema(s),
			TableName:  tableName,
		})
		require.NoError(s.t, err)
		require.Len(s.t, columns.Columns, 2)
		require.Equal(s.t, "id", columns.Columns[0].Name)
		require.True(s.t, columns.Columns[0].IsKey)
		cmp, err := source.CompareServerVersion(s.t.Context(), "8")
		require.NoError(s.t, err)
		if source.Config.Flavor == protos.MySqlFlavor_MYSQL_MARIA {
			require.Equal(s.t, "int(11)", columns.Columns[0].Type)
		} else if cmp < 0 {
			require.Equal(s.t, "int(11)", columns.Columns[0].Type)
		} else {
			require.Equal(s.t, "int", columns.Columns[0].Type)
		}
		require.Equal(s.t, "val", columns.Columns[1].Name)
		require.False(s.t, columns.Columns[1].IsKey)
		require.Equal(s.t, "text", columns.Columns[1].Type)
	case *MongoSource:
		// GetColumns is not implemented for Mongo
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", source))
	}
}

func (s APITestSuite) TestGetColumnsNullability() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("GetColumns is not implemented for Mongo")
	}

	tableName := "columns_nullability"
	srcTableName := AttachSchema(s, tableName)
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, req text not null, opt text)", srcTableName)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, req, opt) VALUES (1, 'required', NULL)", srcTableName)))

	peer := s.source.GeneratePeer(s.t)
	response, err := s.GetColumns(s.t.Context(), &protos.TableColumnsRequest{
		PeerName:   peer.Name,
		SchemaName: Schema(s),
		TableName:  tableName,
	})
	require.NoError(s.t, err)
	require.Len(s.t, response.Columns, 3)

	columns := make(map[string]*protos.ColumnsItem, len(response.Columns))
	for _, column := range response.Columns {
		columns[column.Name] = column
	}

	require.True(s.t, columns["id"].IsKey, "id is the primary key")
	require.False(s.t, columns["id"].Nullable, "a primary key column is never nullable")
	require.False(s.t, columns["req"].IsKey)
	require.False(s.t, columns["req"].Nullable, "req is declared NOT NULL")
	require.False(s.t, columns["opt"].IsKey)
	require.True(s.t, columns["opt"].Nullable, "opt has no NOT NULL constraint")

	if _, ok := s.source.(*PostgresSource); ok {
		require.True(s.t, columns["id"].IsReplicaIdentity, "default replica identity is the primary key")
		require.False(s.t, columns["req"].IsReplicaIdentity)
		require.False(s.t, columns["opt"].IsReplicaIdentity)
	}
}

func (s APITestSuite) TestGetTablesExcludeViews() {
	tableName := "test_table"
	viewName := "test_view"

	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) VALUES (1, 'foo')", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE VIEW %s AS SELECT * FROM %s", AttachSchema(s, viewName), AttachSchema(s, tableName))))
	case *MongoSource:
		adminClient := s.Source().(*MongoSource).AdminClient()
		res, err := adminClient.Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "foo"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		require.NoError(s.t, adminClient.Database(Schema(s)).CreateView(s.t.Context(), viewName, tableName, bson.A{}))
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	peer := s.source.GeneratePeer(s.t)
	tablesInSchema, err := s.GetTablesInSchema(s.t.Context(), &protos.SchemaTablesRequest{
		PeerName:   peer.Name,
		SchemaName: Schema(s),
	})
	require.NoError(s.t, err)

	tableNames := make([]string, len(tablesInSchema.Tables))
	for i, table := range tablesInSchema.Tables {
		tableNames[i] = table.TableName
	}
	require.Contains(s.t, tableNames, tableName, "table should be in the list")
	require.NotContains(s.t, tableNames, viewName, "view should not be in the list")
}

func (s APITestSuite) TestGetTablesUnloggedNotMirrorable() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("unlogged tables are a postgres concept")
	}

	tableName := "test_unlogged_table"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE UNLOGGED TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))

	peer := s.source.GeneratePeer(s.t)

	findTable := func(cdcEnabled bool) *protos.TableResponse {
		resp, err := s.GetTablesInSchema(s.t.Context(), &protos.SchemaTablesRequest{
			PeerName:   peer.Name,
			SchemaName: Schema(s),
			CdcEnabled: cdcEnabled,
		})
		require.NoError(s.t, err)
		for _, table := range resp.Tables {
			if table.TableName == tableName {
				return table
			}
		}
		require.Fail(s.t, "unlogged table should be listed")
		return nil
	}

	cdcTable := findTable(true)
	require.True(s.t, cdcTable.IsUnlogged, "table should be reported as unlogged")
	require.True(s.t, cdcTable.HasPrimaryKeyOrReplicaIdentity, "table has a primary key")
	require.False(s.t, cdcTable.CanMirror, "unlogged table cannot be mirrored via cdc")

	initialLoadTable := findTable(false)
	require.True(s.t, initialLoadTable.CanMirror, "unlogged table can be mirrored via initial load")
}

func (s APITestSuite) TestScripts() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only run with pg so only one test against scripts runs")
	}

	script := &protos.Script{
		Id:     -1,
		Name:   "apitest",
		Lang:   "lua",
		Source: "test",
	}
	postResponse, err := s.PostScript(s.t.Context(), &protos.PostScriptRequest{
		Script: script,
	})
	require.NoError(s.t, err)

	getResponse, err := s.GetScripts(s.t.Context(), &protos.GetScriptsRequest{
		Id: postResponse.Id,
	})
	require.NoError(s.t, err)
	require.Len(s.t, getResponse.Scripts, 1)
	script.Id = getResponse.Scripts[0].Id
	require.Equal(s.t, "apitest", getResponse.Scripts[0].Name)
	require.Equal(s.t, "lua", getResponse.Scripts[0].Lang)
	require.Equal(s.t, "test", getResponse.Scripts[0].Source)

	script.Name = "apitest2"
	postResponse, err = s.PostScript(s.t.Context(), &protos.PostScriptRequest{
		Script: script,
	})
	require.NoError(s.t, err)
	require.Equal(s.t, script.Id, postResponse.Id)

	getResponse, err = s.GetScripts(s.t.Context(), &protos.GetScriptsRequest{
		Id: postResponse.Id,
	})
	require.NoError(s.t, err)
	require.Len(s.t, getResponse.Scripts, 1)
	require.Equal(s.t, "apitest2", getResponse.Scripts[0].Name)

	getResponse, err = s.GetScripts(s.t.Context(), &protos.GetScriptsRequest{
		Id: -1,
	})
	require.NoError(s.t, err)
	var contains bool
	for _, responseScript := range getResponse.Scripts {
		if responseScript.Name == script.Name {
			contains = true
			break
		}
	}
	if !contains {
		require.Fail(s.t, "script missing from listing")
	}

	_, err = s.DeleteScript(s.t.Context(), &protos.DeleteScriptRequest{
		Id: script.Id,
	})
	require.NoError(s.t, err)

	getResponse, err = s.GetScripts(s.t.Context(), &protos.GetScriptsRequest{
		Id: -1,
	})
	require.NoError(s.t, err)
	for _, responseScript := range getResponse.Scripts {
		if responseScript.Name == script.Name {
			require.Fail(s.t, "script not deleted")
		}
	}
}

func (s APITestSuite) TestMySQLFlavorSwap() {
	my, ok := s.source.(*MySqlSource)
	if !ok {
		s.t.Skip("only for MySQL")
	}

	peer := s.source.GeneratePeer(s.t)
	peer.GetMysqlConfig().Flavor = protos.MySqlFlavor_MYSQL_MARIA
	response, err := s.ValidatePeer(s.t.Context(), &protos.ValidatePeerRequest{
		Peer: peer,
	})

	if my.Config.Flavor != protos.MySqlFlavor_MYSQL_MARIA {
		require.Error(s.t, err)
		grpcStatus, ok := status.FromError(err)
		require.True(s.t, ok, "expected error to be gRPC status")
		require.Equal(s.t, codes.FailedPrecondition, grpcStatus.Code())
		require.Equal(s.t, protos.ValidatePeerStatus_INVALID, response.Status)
		require.Equal(s.t,
			"failed to validate peer mysql: server appears to be MySQL but flavor is set to MariaDB", grpcStatus.Message())
	}
}

func (s APITestSuite) TestResyncCompleted() {
	tableName := "valid"
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_completed_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotNumRowsPerPartition = 3
	flowConnConfig.SnapshotMaxParallelWorkers = 7
	flowConnConfig.SnapshotNumTablesInParallel = 13
	flowConnConfig.IdleTimeoutSeconds = 9
	flowConnConfig.MaxBatchSize = 5040
	flowConnConfig.Flags = []string{"dummy_config"}
	// if true, then the flow will be resynced
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	RequireEqualTables(s.ch, tableName, cols)

	configBeforeResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	// tags are explicitly updated via a separate call, so here we update tags before resync to validate they are persisted after resync
	_, err = s.CreateOrReplaceFlowTags(s.t.Context(), &protos.CreateOrReplaceFlowTagsRequest{
		FlowName: flowConnConfig.FlowJobName,
		Tags: []*protos.FlowTag{
			{Key: common.PipeNameTag, Value: "test"},
		},
	})
	require.NoError(s.t, err)

	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'resync')", AttachSchema(s, tableName))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "resync"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "resync", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	EnvWaitForFinished(s.t, env, time.Minute)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "resync 2", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	EnvWaitForFinished(s.t, env, time.Minute)

	// check that custom config options persist across resync
	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	configBeforeResync.Resync = true
	require.EqualExportedValues(s.t, configBeforeResync, configAfterResync)

	// check that tags persist across resync
	tagsResp, err := s.GetFlowTags(s.t.Context(), &protos.GetFlowTagsRequest{
		FlowName: flowConnConfig.FlowJobName,
	})
	require.NoError(s.t, err)
	require.Len(s.t, tagsResp.Tags, 1)
	tagMap := make(map[string]string, len(tagsResp.Tags))
	for _, tag := range tagsResp.Tags {
		tagMap[tag.Key] = tag.Value
	}
	require.Equal(s.t, "test", tagMap[common.PipeNameTag])
}

func (s APITestSuite) TestResyncRunningKeepsInternalVersion() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("version handling is source-agnostic, only run for postgres")
	}

	tableName := "resync_running_version"
	cols := "id,val"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))

	const oldVersion = shared.InternalVersion_Latest - 1
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_running_version_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.Env = map[string]string{"PEERDB_FORCE_INTERNAL_VERSION": strconv.FormatUint(uint64(oldVersion), 10)}

	_, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for mirror to be in cdc", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	RequireEqualTables(s.ch, tableName, cols)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, time.Minute, "wait for mirror to pause", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					RemovedEnv: []string{"PEERDB_FORCE_INTERNAL_VERSION"},
				},
			},
		},
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, time.Minute, "wait for env override removal", func() bool {
		config, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
		if err != nil {
			s.t.Log(err)
			return false
		}
		_, ok := config.Env["PEERDB_FORCE_INTERNAL_VERSION"]
		return !ok && env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (2,'resync')", AttachSchema(s, tableName))))
	runIDBeforeResync := EnvGetRunID(s.t, env)
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.NoError(s.t, err)

	EnvWaitFor(s.t, env, 5*time.Minute, "wait for resync ContinueAsNew", func() bool {
		return EnvGetRunID(s.t, env) != runIDBeforeResync
	})
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for resynced mirror to be in cdc", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTables(env, s.ch, "resync", tableName, cols)

	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.True(s.t, configAfterResync.Resync)
	require.Equal(s.t, oldVersion, configAfterResync.Version)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

func (s APITestSuite) TestResyncCompletedKeepsInternalVersion() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("version handling is source-agnostic, only run for postgres")
	}

	tableName := "resync_completed_version"
	cols := "id,val"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_completed_version_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true

	_, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	RequireEqualTables(s.ch, tableName, cols)

	const oldVersion = shared.InternalVersion_Latest - 1
	config, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.Equal(s.t, shared.InternalVersion_Latest, config.Version)
	require.NotContains(s.t, config.Env, "PEERDB_FORCE_INTERNAL_VERSION")
	// simulate a mirror created by an older PeerDB
	config.Version = oldVersion
	configBytes, err := proto.Marshal(config)
	require.NoError(s.t, err)
	_, err = s.catalog.Exec(s.t.Context(),
		"UPDATE flows SET config_proto = $1 WHERE name = $2", configBytes, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (2,'resync')", AttachSchema(s, tableName))))
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "resync", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	EnvWaitForFinished(s.t, env, time.Minute)

	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.True(s.t, configAfterResync.Resync)
	require.Equal(s.t, oldVersion, configAfterResync.Version)
}

// TestResyncWithSnapshotConfigOnRunningPipe verifies that snapshot tuning parameters
// (max_parallel_workers, num_tables_in_parallel, num_rows_per_partition,
// num_partitions_override) supplied via FlowConfigUpdate on a RESYNC state
// change are applied to the resynced flow and persisted in the catalog config.
func (s APITestSuite) TestResyncWithSnapshotConfigOnRunningPipe() {
	tableName := "resync_snap_run_cfg"
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_snap_cfg_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = false
	flowConnConfig.SnapshotMaxParallelWorkers = 1
	flowConnConfig.SnapshotNumTablesInParallel = 1
	flowConnConfig.SnapshotNumRowsPerPartition = 100
	flowConnConfig.SnapshotNumPartitionsOverride = 1

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for mirror to be in cdc", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	RequireEqualTables(s.ch, tableName, cols)

	// add a row so the resync has something to snapshot
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'resync')", AttachSchema(s, tableName))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "resync"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	}

	const (
		newMaxParallelWorkers    uint32 = 4
		newNumTablesInParallel   uint32 = 2
		newNumRowsPerPartition   uint32 = 500
		newNumPartitionsOverride uint32 = 7
	)

	runIDBeforeResync := EnvGetRunID(s.t, env)
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					SnapshotMaxParallelWorkers:    newMaxParallelWorkers,
					SnapshotNumTablesInParallel:   newNumTablesInParallel,
					SnapshotNumRowsPerPartition:   newNumRowsPerPartition,
					SnapshotNumPartitionsOverride: newNumPartitionsOverride,
				},
			},
		},
	})
	require.NoError(s.t, err)

	EnvWaitFor(s.t, env, 5*time.Minute, "wait for resync ContinueAsNew", func() bool {
		return EnvGetRunID(s.t, env) != runIDBeforeResync
	})
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for resynced mirror to be in cdc", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTables(env, s.ch, "resync with snapshot config override", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.Equal(s.t, newMaxParallelWorkers, configAfterResync.SnapshotMaxParallelWorkers,
		"SnapshotMaxParallelWorkers should be overridden after resync")
	require.Equal(s.t, newNumTablesInParallel, configAfterResync.SnapshotNumTablesInParallel,
		"SnapshotNumTablesInParallel should be overridden after resync")
	require.Equal(s.t, newNumRowsPerPartition, configAfterResync.SnapshotNumRowsPerPartition,
		"SnapshotNumRowsPerPartition should be overridden after resync")
	require.Equal(s.t, newNumPartitionsOverride, configAfterResync.SnapshotNumPartitionsOverride,
		"SnapshotNumPartitionsOverride should be overridden after resync")

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

// TestResyncWithSnapshotConfigOnCompletedSnapshotOnlyPipe verifies that snapshot tuning parameters
// supplied via FlowConfigUpdate on a RESYNC state change are applied to an InitialSnapshotOnly
// flow that has already completed, and that the override is persisted in the catalog config.
func (s APITestSuite) TestResyncWithSnapshotConfigOnCompletedSnapshotOnlyPipe() {
	tableName := "resync_snap_done_cfg"
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_snap_done_cfg_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotMaxParallelWorkers = 1
	flowConnConfig.SnapshotNumTablesInParallel = 1
	flowConnConfig.SnapshotNumRowsPerPartition = 100
	flowConnConfig.SnapshotNumPartitionsOverride = 1

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	RequireEqualTables(s.ch, tableName, cols)

	// add a row so the resync has something to snapshot
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'resync')", AttachSchema(s, tableName))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "resync"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	}

	const (
		newMaxParallelWorkers    uint32 = 4
		newNumTablesInParallel   uint32 = 2
		newNumRowsPerPartition   uint32 = 500
		newNumPartitionsOverride uint32 = 7
	)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					SnapshotMaxParallelWorkers:    newMaxParallelWorkers,
					SnapshotNumTablesInParallel:   newNumTablesInParallel,
					SnapshotNumRowsPerPartition:   newNumRowsPerPartition,
					SnapshotNumPartitionsOverride: newNumPartitionsOverride,
				},
			},
		},
	})
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "resync completed snapshot-only with config override", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	EnvWaitForFinished(s.t, env, time.Minute)

	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.Equal(s.t, newMaxParallelWorkers, configAfterResync.SnapshotMaxParallelWorkers,
		"SnapshotMaxParallelWorkers should be overridden after resync")
	require.Equal(s.t, newNumTablesInParallel, configAfterResync.SnapshotNumTablesInParallel,
		"SnapshotNumTablesInParallel should be overridden after resync")
	require.Equal(s.t, newNumRowsPerPartition, configAfterResync.SnapshotNumRowsPerPartition,
		"SnapshotNumRowsPerPartition should be overridden after resync")
	require.Equal(s.t, newNumPartitionsOverride, configAfterResync.SnapshotNumPartitionsOverride,
		"SnapshotNumPartitionsOverride should be overridden after resync")

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

// TestResyncWithSnapshotConfigDuringSnapshot verifies that snapshot tuning parameters supplied via
// FlowConfigUpdate on a RESYNC state change issued while the flow is still in STATUS_SNAPSHOT
// (initial snapshot in-flight) are applied to the resynced flow and persisted in the catalog.
func (s APITestSuite) TestResyncWithSnapshotConfigDuringSnapshot() {
	tableName := "resync_during_snap_cfg"
	var cols string
	const initialRowCount = 2000
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		values := make([]string, 0, initialRowCount)
		for i := 1; i <= initialRowCount; i++ {
			values = append(values, fmt.Sprintf("(%d,'v%d')", i, i))
		}
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) VALUES %s",
				AttachSchema(s, tableName), strings.Join(values, ","))))
		cols = "id,val"
	case *MongoSource:
		docs := make([]any, 0, initialRowCount)
		for i := 1; i <= initialRowCount; i++ {
			docs = append(docs, bson.D{bson.E{Key: "id", Value: i}, bson.E{Key: "val", Value: fmt.Sprintf("v%d", i)}})
		}
		_, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertMany(s.t.Context(), docs, options.InsertMany())
		require.NoError(s.t, err)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_during_snap_cfg_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = false
	flowConnConfig.SnapshotMaxParallelWorkers = 1
	flowConnConfig.SnapshotNumTablesInParallel = 1
	flowConnConfig.SnapshotNumRowsPerPartition = 10
	flowConnConfig.SnapshotNumPartitionsOverride = 0

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	EnvWaitFor(s.t, env, 5*time.Minute, "wait for mirror to enter snapshot", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_SNAPSHOT
	})

	const (
		newMaxParallelWorkers    uint32 = 4
		newNumTablesInParallel   uint32 = 2
		newNumRowsPerPartition   uint32 = 500
		newNumPartitionsOverride uint32 = 7
	)

	// Trigger resync while initial snapshot is still running.
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					SnapshotMaxParallelWorkers:    newMaxParallelWorkers,
					SnapshotNumTablesInParallel:   newNumTablesInParallel,
					SnapshotNumRowsPerPartition:   newNumRowsPerPartition,
					SnapshotNumPartitionsOverride: newNumPartitionsOverride,
				},
			},
		},
	})
	require.NoError(s.t, err)

	EnvWaitFor(s.t, env, 5*time.Minute, "wait for mirror to be in cdc", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTables(env, s.ch, "resync during snapshot with config override", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.Equal(s.t, newMaxParallelWorkers, configAfterResync.SnapshotMaxParallelWorkers,
		"SnapshotMaxParallelWorkers should be overridden after resync")
	require.Equal(s.t, newNumTablesInParallel, configAfterResync.SnapshotNumTablesInParallel,
		"SnapshotNumTablesInParallel should be overridden after resync")
	require.Equal(s.t, newNumRowsPerPartition, configAfterResync.SnapshotNumRowsPerPartition,
		"SnapshotNumRowsPerPartition should be overridden after resync")
	require.Equal(s.t, newNumPartitionsOverride, configAfterResync.SnapshotNumPartitionsOverride,
		"SnapshotNumPartitionsOverride should be overridden after resync")

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

// TestResyncWithSnapshotConfigOnPausedPipe verifies that snapshot tuning parameters supplied via
// FlowConfigUpdate on a RESYNC state change issued while the flow is PAUSED are applied to the
// resynced flow and persisted in the catalog.
func (s APITestSuite) TestResyncWithSnapshotConfigOnPausedPipe() {
	tableName := "resync_paused_snap_cfg"
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_paused_snap_cfg_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = false
	flowConnConfig.SnapshotMaxParallelWorkers = 1
	flowConnConfig.SnapshotNumTablesInParallel = 1
	flowConnConfig.SnapshotNumRowsPerPartition = 100
	flowConnConfig.SnapshotNumPartitionsOverride = 1

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for mirror to be in cdc", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	RequireEqualTables(s.ch, tableName, cols)

	// Pause the flow.
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, time.Minute, "wait for mirror to pause", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})

	// Insert while paused, so the row can only reach the destination through the resync snapshot.
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'resync')", AttachSchema(s, tableName))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "resync"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	}

	const (
		newMaxParallelWorkers    uint32 = 4
		newNumTablesInParallel   uint32 = 2
		newNumRowsPerPartition   uint32 = 500
		newNumPartitionsOverride uint32 = 7
	)

	// Issue resync while paused, with snapshot config overrides.
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					SnapshotMaxParallelWorkers:    newMaxParallelWorkers,
					SnapshotNumTablesInParallel:   newNumTablesInParallel,
					SnapshotNumRowsPerPartition:   newNumRowsPerPartition,
					SnapshotNumPartitionsOverride: newNumPartitionsOverride,
				},
			},
		},
	})
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "resync from paused with snapshot config override", tableName, cols)
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	configAfterResync, err := s.loadConfigFromCatalog(s.t.Context(), flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	require.Equal(s.t, newMaxParallelWorkers, configAfterResync.SnapshotMaxParallelWorkers,
		"SnapshotMaxParallelWorkers should be overridden after resync")
	require.Equal(s.t, newNumTablesInParallel, configAfterResync.SnapshotNumTablesInParallel,
		"SnapshotNumTablesInParallel should be overridden after resync")
	require.Equal(s.t, newNumRowsPerPartition, configAfterResync.SnapshotNumRowsPerPartition,
		"SnapshotNumRowsPerPartition should be overridden after resync")
	require.Equal(s.t, newNumPartitionsOverride, configAfterResync.SnapshotNumPartitionsOverride,
		"SnapshotNumPartitionsOverride should be overridden after resync")

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

type chTableInfo struct {
	// column name to ClickHouse type
	columns      map[string]string
	uuid         string
	sortingKey   string
	partitionKey string
}

func (s APITestSuite) getCHTableInfo(ch clickhouse_driver.Conn, table string) chTableInfo {
	ctx := s.t.Context()
	database := clickhouse.QuoteLiteral(s.ch.connector.Config.Database)
	normalizeKey := strings.NewReplacer("(", "", ")", "", "`", "", " ", "").Replace

	var info chTableInfo
	require.NoError(s.t, ch.QueryRow(ctx, fmt.Sprintf(
		"SELECT toString(uuid), sorting_key, partition_key FROM system.tables WHERE database=%s AND name=%s",
		database, clickhouse.QuoteLiteral(table),
	)).Scan(&info.uuid, &info.sortingKey, &info.partitionKey))
	info.sortingKey = normalizeKey(info.sortingKey)
	info.partitionKey = normalizeKey(info.partitionKey)

	rows, err := ch.Query(ctx, fmt.Sprintf(
		"SELECT name, type FROM system.columns WHERE database=%s AND table=%s",
		database, clickhouse.QuoteLiteral(table),
	))
	require.NoError(s.t, err)
	defer rows.Close()
	info.columns = make(map[string]string)
	for rows.Next() {
		var name, colType string
		require.NoError(s.t, rows.Scan(&name, &colType))
		info.columns[name] = colType
	}
	require.NoError(s.t, rows.Err())
	return info
}

// TestTableLevelResyncUpdatesTableSettings resyncs one of two tables with a new ordering key, partition
// expression, nullable column, widened column type and an excluded column; the other table must be untouched.
func (s APITestSuite) TestTableLevelResyncUpdatesTableSettings() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("column settings don't apply to Mongo's fixed _id/doc destination schema")
	}
	if mySource, isMysql := s.source.(*MySqlSource); isMysql {
		cmp, err := mySource.CompareServerVersion(s.t.Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
		require.NoError(s.t, err)
		if cmp < 0 {
			s.t.Skip("column exclusion requires binlog_row_metadata, not supported by this mysql version")
		}
	}

	ctx := s.t.Context()
	resyncSource := AttachSchema(s, "table_resync_orders")
	retainedSource := AttachSchema(s, "table_resync_customers")
	resyncDestination := AddSuffix(s, "table_resync_orders")
	retainedDestination := AddSuffix(s, "table_resync_customers")

	for _, table := range []string{resyncSource, retainedSource} {
		require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
			"CREATE TABLE %s(id int primary key, customer_id int not null, val text, amount int, note text)", table)))
		require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
			"INSERT INTO %s(id, customer_id, val, amount, note) VALUES (1, 10, 'initial', 100, 'n1')", table)))
	}

	oldOrdering := []*protos.ColumnSetting{{SourceName: "id", Ordering: 1}}
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "table_level_resync_" + s.suffix,
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: resyncSource, DestinationTableIdentifier: resyncDestination, Columns: oldOrdering},
			{SourceTableIdentifier: retainedSource, DestinationTableIdentifier: retainedDestination, Columns: oldOrdering},
		},
		Destination: s.ch.Peer().Name,
	}
	flowConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConfig.DoInitialSnapshot = true

	response, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(ctx, s.catalog, tc, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table-resync mirror to enter CDC", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTablesWithNames(env, s.ch, "initial selected table", "table_resync_orders",
		resyncDestination, "id,customer_id,val,amount,note")
	EnvWaitForEqualTablesWithNames(env, s.ch, "initial retained table", "table_resync_customers",
		retainedDestination, "id,customer_id,val,amount,note")

	ch, err := connclickhouse.Connect(ctx, nil, s.ch.Peer().GetClickhouseConfig())
	require.NoError(s.t, err)
	defer ch.Close()

	resyncBefore := s.getCHTableInfo(ch, resyncDestination)
	retainedBefore := s.getCHTableInfo(ch, retainedDestination)
	for _, info := range []chTableInfo{resyncBefore, retainedBefore} {
		require.Equal(s.t, "id", info.sortingKey)
		require.Empty(s.t, info.partitionKey)
		require.Equal(s.t, "String", info.columns["val"])
		require.Equal(s.t, "Int32", info.columns["amount"])
		require.Equal(s.t, "String", info.columns["note"])
	}

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause before table resync", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})

	// This row must be picked up by the fresh table snapshot even though the main
	// CDC loop is paused.
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, customer_id, val, amount, note) VALUES (2, 20, 'during-pause', 200, 'n2')", resyncSource)))

	newMapping := proto.CloneOf(flowConfig.TableMappings[0])
	newMapping.Columns = []*protos.ColumnSetting{
		{SourceName: "customer_id", Ordering: 1},
		{SourceName: "id", Ordering: 2},
		{SourceName: "val", NullableEnabled: true},
		{SourceName: "amount", DestinationType: "Int64"},
	}
	newMapping.Exclude = []string{"note"}
	newMapping.PartitionByExpr = "customer_id % 4"
	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{ResyncTables: []*protos.TableMapping{newMapping}},
			},
		},
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for table-level resync to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTablesWithNames(env, s.ch, "selected table after resync", "table_resync_orders",
		resyncDestination, "id,customer_id,val")

	resyncAfter := s.getCHTableInfo(ch, resyncDestination)
	require.NotEqual(s.t, resyncBefore.uuid, resyncAfter.uuid, "selected table should have been replaced")
	require.Equal(s.t, "customer_id,id", resyncAfter.sortingKey)
	require.Equal(s.t, "customer_id%4", resyncAfter.partitionKey)
	require.Equal(s.t, "Nullable(String)", resyncAfter.columns["val"])
	require.Equal(s.t, "Int64", resyncAfter.columns["amount"])
	require.NotContains(s.t, resyncAfter.columns, "note")
	require.Equal(s.t, retainedBefore, s.getCHTableInfo(ch, retainedDestination), "unselected table must not be replaced")

	var oldResyncTableCount uint64
	require.NoError(s.t, ch.QueryRow(ctx, fmt.Sprintf(
		"SELECT count() FROM system.tables WHERE database=%s AND name=%s",
		clickhouse.QuoteLiteral(s.ch.connector.Config.Database),
		clickhouse.QuoteLiteral(resyncDestination+shared.CDCResyncTableSuffix),
	)).Scan(&oldResyncTableCount))
	require.Zero(s.t, oldResyncTableCount, "the exchanged old table should be dropped")

	catalogConfig, err := s.loadConfigFromCatalog(ctx, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	idx := slices.IndexFunc(catalogConfig.TableMappings, func(tm *protos.TableMapping) bool {
		return tm.SourceTableIdentifier == newMapping.SourceTableIdentifier
	})
	require.GreaterOrEqual(s.t, idx, 0)
	require.True(s.t, proto.Equal(newMapping, catalogConfig.TableMappings[idx]),
		"updated table mapping should be persisted in the catalog")

	// Both the rebuilt and untouched tables must continue receiving CDC. The NULL only round-trips
	// into the rebuilt table, where val is now Nullable.
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, customer_id, val, amount, note) VALUES (3, 30, NULL, 300, 'n3')", resyncSource)))
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, customer_id, val, amount, note) VALUES (3, 30, 'after-resync', 300, 'n3')", retainedSource)))
	EnvWaitForEqualTablesWithNames(env, s.ch, "selected table CDC after resync", "table_resync_orders",
		resyncDestination, "id,customer_id,val")
	EnvWaitForEqualTablesWithNames(env, s.ch, "retained table CDC after resync", "table_resync_customers",
		retainedDestination, "id,customer_id,val,amount,note")

	// The row comparison treats NULL and '' as equal, so check the NULL that arrived via CDC directly:
	// normalize must use the new mapping, where val is Nullable.
	var amountSum int64
	var nullVals uint64
	require.NoError(s.t, ch.QueryRow(ctx, fmt.Sprintf("SELECT sum(amount), countIf(val IS NULL) FROM %s FINAL",
		clickhouse.QuoteIdentifier(resyncDestination))).Scan(&amountSum, &nullVals))
	require.Equal(s.t, int64(600), amountSum)
	require.Equal(s.t, uint64(1), nullVals)

	env.Cancel(ctx)
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestTableLevelResyncRejectsInvalidRequest() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("test uses a SQL source")
	}

	ctx := s.t.Context()
	source := AttachSchema(s, "table_resync_invalid")
	destination := AddSuffix(s, "table_resync_invalid")
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", source)))
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s(id, val) VALUES (1, 'a')", source)))

	// Each case runs against its own mirror, so mirror-level settings like env only apply to that case.
	for i, tc := range []struct {
		name string
		env  map[string]string
		// mapping returns the table to resync, given the mirror's table mappings.
		mapping  func(mirrorMappings []*protos.TableMapping) *protos.TableMapping
		errorMsg string
	}{
		{
			name: "table outside mirror",
			mapping: func([]*protos.TableMapping) *protos.TableMapping {
				return &protos.TableMapping{
					SourceTableIdentifier:      AttachSchema(s, "table_resync_missing"),
					DestinationTableIdentifier: AddSuffix(s, "table_resync_missing"),
				}
			},
			errorMsg: "is not part of the mirror",
		},
		{
			name: "PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN enabled",
			env:  map[string]string{"PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN": "true"},
			mapping: func(mirrorMappings []*protos.TableMapping) *protos.TableMapping {
				return proto.CloneOf(mirrorMappings[0])
			},
			errorMsg: "PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN",
		},
	} {
		connectionGen := FlowConnectionGenerationConfig{
			FlowJobName: fmt.Sprintf("table_level_resync_invalid_%d_%s", i, s.suffix),
			TableMappings: []*protos.TableMapping{
				{SourceTableIdentifier: source, DestinationTableIdentifier: fmt.Sprintf("%s_%d", destination, i)},
			},
			Destination: s.ch.Peer().Name,
		}
		flowConfig := connectionGen.GenerateFlowConnectionConfigs(s)
		flowConfig.DoInitialSnapshot = true
		flowConfig.Env = tc.env

		response, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConfig})
		require.NoError(s.t, err, tc.name)
		require.NotNil(s.t, response, tc.name)

		temporalClient := NewTemporalClient(s.t)
		env, err := GetPeerflow(ctx, s.catalog, temporalClient, flowConfig.FlowJobName)
		require.NoError(s.t, err, tc.name)
		SetupCDCFlowStatusQuery(s.t, env, flowConfig)
		EnvWaitFor(s.t, env, 3*time.Minute, "wait for table-resync mirror to enter CDC", func() bool {
			return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
		})

		_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
			FlowJobName:        flowConfig.FlowJobName,
			RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
		})
		require.NoError(s.t, err, tc.name)
		EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause before table resync", func() bool {
			return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
		})

		// Invalid resync requests are rejected by the API and leave the mirror paused.
		_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
			FlowJobName:        flowConfig.FlowJobName,
			RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
			FlowConfigUpdate: &protos.FlowConfigUpdate{
				Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
					CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
						ResyncTables: []*protos.TableMapping{tc.mapping(flowConfig.TableMappings)},
					},
				},
			},
		})
		require.Error(s.t, err, tc.name)
		require.Equal(s.t, codes.InvalidArgument, status.Code(err), tc.name)
		require.ErrorContains(s.t, err, tc.errorMsg, tc.name)
		require.Equal(s.t, protos.FlowStatus_STATUS_PAUSED, env.GetFlowStatus(s.t), tc.name)

		env.Cancel(ctx)
		RequireEnvCanceled(s.t, env)
	}
}

// TestTableLevelResyncRejectsNonClickHouseDestination checks that the API rejects table-level resync
// for a mirror whose destination is not ClickHouse, and leaves the mirror paused.
func (s APITestSuite) TestTableLevelResyncRejectsNonClickHouseDestination() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("uses the ancillary Postgres peer as destination, only started for Postgres sources")
	}

	ctx := s.t.Context()
	source := AttachSchema(s, "table_resync_non_ch")
	destination := AttachSchema(s, "table_resync_non_ch_dst")
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", source)))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "table_level_resync_non_ch_" + s.suffix,
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: source, DestinationTableIdentifier: destination},
		},
		Destination: s.pg.GeneratePeer(s.t).Name,
	}
	flowConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	response, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	temporalClient := NewTemporalClient(s.t)
	env, err := GetPeerflow(ctx, s.catalog, temporalClient, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for mirror to enter CDC", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause before table resync", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					ResyncTables: []*protos.TableMapping{proto.CloneOf(flowConfig.TableMappings[0])},
				},
			},
		},
	})
	require.Error(s.t, err)
	require.Equal(s.t, codes.InvalidArgument, status.Code(err))
	require.ErrorContains(s.t, err, "only supported for ClickHouse destinations")
	require.Equal(s.t, protos.FlowStatus_STATUS_PAUSED, env.GetFlowStatus(s.t))

	env.Cancel(ctx)
	RequireEnvCanceled(s.t, env)
}

// TestCancelTableLevelResync cancels a table-level resync while its setup is blocked on a source table
// lock, and checks that the mirror resumes CDC into the untouched original table.
func (s APITestSuite) TestCancelTableLevelResync() {
	pgSource, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("test blocks resync setup with a Postgres table lock")
	}

	ctx := s.t.Context()
	source := AttachSchema(s, "table_resync_cancel")
	destination := AddSuffix(s, "table_resync_cancel")
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s(id int primary key, val text, note text)", source)))
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s(id, val, note) VALUES (1, 'a', 'n1')", source)))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "table_level_resync_cancel_" + s.suffix,
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: source, DestinationTableIdentifier: destination},
		},
		Destination: s.ch.Peer().Name,
	}
	flowConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConfig.DoInitialSnapshot = true

	response, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(ctx, s.catalog, tc, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table-resync mirror to enter CDC", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	defer env.Cancel(ctx)
	EnvWaitForEqualTablesWithNames(env, s.ch, "initial load", "table_resync_cancel", destination, "id,val,note")

	_, err = s.CancelTableResync(ctx, &protos.CancelTableResyncRequest{FlowJobName: flowConfig.FlowJobName})
	require.Equal(s.t, codes.FailedPrecondition, status.Code(err), "nothing to cancel without a table resync")

	ch, err := connclickhouse.Connect(ctx, nil, s.ch.Peer().GetClickhouseConfig())
	require.NoError(s.t, err)
	defer ch.Close()
	tableBefore := s.getCHTableInfo(ch, destination)

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause before table resync", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})

	// Lock before starting the resync so setup cannot finish before we cancel it. Signal the
	// workflow directly because FlowStateChange validates with SELECT ... FROM <table> LIMIT 0,
	// which would also block on this lock. This test still exercises the CancelTableResync API.
	lockConn, err := pgx.ConnectConfig(ctx, pgSource.Conn().Config().Copy())
	require.NoError(s.t, err)
	defer lockConn.Close(context.Background())
	lockTx, err := lockConn.Begin(ctx)
	require.NoError(s.t, err)
	defer func() { _ = lockTx.Rollback(context.Background()) }()
	_, err = lockTx.Exec(ctx, fmt.Sprintf("LOCK TABLE %s IN ACCESS EXCLUSIVE MODE", source))
	require.NoError(s.t, err)

	newMapping := proto.CloneOf(flowConfig.TableMappings[0])
	newMapping.Exclude = []string{"note"}
	SignalWorkflow(ctx, env, model.CDCDynamicPropertiesSignal, &protos.CDCFlowConfigUpdate{
		ResyncTables: []*protos.TableMapping{newMapping},
	})

	// Only count waiters on this table's lock. LOCK TABLE assigns an xid to lockTx, so concurrent
	// tests creating replication slots also wait on lockTx and show up in pg_blocking_pids.
	sourceReadBlocked := func() bool {
		var blocked bool
		require.NoError(s.t, pgSource.Conn().QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM pg_locks
				WHERE locktype = 'relation' AND relation = $1::text::regclass AND NOT granted
			)`, source).Scan(&blocked))
		return blocked
	}
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table resync to block on source table lock", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RESYNC && sourceReadBlocked()
	})
	_, err = s.CancelTableResync(ctx, &protos.CancelTableResyncRequest{FlowJobName: flowConfig.FlowJobName})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for mirror to resume after cancelled resync", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	// pgx sends the cancel request for a cancelled query asynchronously, so the blocked backend can
	// outlive the activity for a moment. A read that was never cancelled stays blocked on the lock.
	EnvWaitFor(s.t, env, time.Minute, "wait for cancelled resync source read to stop", func() bool {
		return !sourceReadBlocked()
	})
	require.NoError(s.t, lockTx.Rollback(ctx))

	require.Equal(s.t, tableBefore, s.getCHTableInfo(ch, destination), "cancelled resync must not replace the table")
	catalogConfig, err := s.loadConfigFromCatalog(ctx, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	require.Len(s.t, catalogConfig.TableMappings, 1)
	require.True(s.t, proto.Equal(flowConfig.TableMappings[0], catalogConfig.TableMappings[0]),
		"cancelled resync must not change the catalog table mapping")
	var resyncSchemaRows int64
	require.NoError(s.t, s.catalog.QueryRow(ctx,
		"SELECT count(*) FROM table_schema_mapping WHERE flow_name = $1 AND table_name = $2",
		flowConfig.FlowJobName, destination+shared.CDCResyncTableSuffix,
	).Scan(&resyncSchemaRows))
	require.Zero(s.t, resyncSchemaRows, "schema of the cancelled resync table should be cleaned up")

	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s(id, val, note) VALUES (2, 'b', 'n2')", source)))
	EnvWaitForEqualTablesWithNames(env, s.ch, "CDC after cancelled resync", "table_resync_cancel", destination, "id,val,note")

	env.Cancel(ctx)
	RequireEnvCanceled(s.t, env)
}

// TestTableLevelResyncRevertsColumnSettings goes the other way: a nullable column becomes non-nullable,
// a type override is dropped, and a previously excluded column is brought back.
func (s APITestSuite) TestTableLevelResyncRevertsColumnSettings() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("column settings don't apply to Mongo's fixed _id/doc destination schema")
	}
	if mySource, isMysql := s.source.(*MySqlSource); isMysql {
		cmp, err := mySource.CompareServerVersion(s.t.Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
		require.NoError(s.t, err)
		if cmp < 0 {
			s.t.Skip("column exclusion requires binlog_row_metadata, not supported by this mysql version")
		}
	}

	ctx := s.t.Context()
	source := AttachSchema(s, "table_resync_revert")
	destination := AddSuffix(s, "table_resync_revert")
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s(id int primary key, val text, amount int, note text)", source)))
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, val, amount, note) VALUES (1, 'a', 1, 'n1'), (2, NULL, 2, 'n2')", source)))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "table_level_resync_revert_" + s.suffix,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      source,
			DestinationTableIdentifier: destination,
			Columns: []*protos.ColumnSetting{
				{SourceName: "val", NullableEnabled: true},
				{SourceName: "amount", DestinationType: "Int64"},
			},
			Exclude: []string{"note"},
		}},
		Destination: s.ch.Peer().Name,
	}
	flowConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConfig.DoInitialSnapshot = true

	response, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(ctx, s.catalog, tc, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table-resync mirror to enter CDC", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTablesWithNames(env, s.ch, "initial table", "table_resync_revert", destination, "id,val")

	ch, err := connclickhouse.Connect(ctx, nil, s.ch.Peer().GetClickhouseConfig())
	require.NoError(s.t, err)
	defer ch.Close()

	before := s.getCHTableInfo(ch, destination)
	require.Equal(s.t, "Nullable(String)", before.columns["val"])
	require.Equal(s.t, "Int64", before.columns["amount"])
	require.NotContains(s.t, before.columns, "note")

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause before table resync", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	newMapping := &protos.TableMapping{
		SourceTableIdentifier:      source,
		DestinationTableIdentifier: destination,
	}
	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{ResyncTables: []*protos.TableMapping{newMapping}},
			},
		},
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for table-level resync to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTablesWithNames(env, s.ch, "table after resync", "table_resync_revert", destination, "id,amount")

	after := s.getCHTableInfo(ch, destination)
	require.NotEqual(s.t, before.uuid, after.uuid, "table should have been replaced")
	require.Equal(s.t, "String", after.columns["val"])
	require.Equal(s.t, "Int32", after.columns["amount"])
	require.Equal(s.t, "String", after.columns["note"])
	catalogConfig, err := s.loadConfigFromCatalog(ctx, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	idx := slices.IndexFunc(catalogConfig.TableMappings, func(tm *protos.TableMapping) bool {
		return tm.SourceTableIdentifier == newMapping.SourceTableIdentifier
	})
	require.GreaterOrEqual(s.t, idx, 0)
	require.True(s.t, proto.Equal(newMapping, catalogConfig.TableMappings[idx]),
		"updated table mapping should be persisted in the catalog")

	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, val, amount, note) VALUES (3, NULL, 3, 'n3')", source)))
	EnvWaitForEqualTablesWithNames(env, s.ch, "table CDC after resync", "table_resync_revert", destination, "id,amount")

	// val is no longer Nullable, so NULLs land as empty strings; note is filled again.
	var emptyVals uint64
	var notes []string
	require.NoError(s.t, ch.QueryRow(ctx, fmt.Sprintf(
		"SELECT countIf(val = ''), groupArray(note) FROM (SELECT val, note FROM %s FINAL ORDER BY id)",
		clickhouse.QuoteIdentifier(destination))).Scan(&emptyVals, &notes))
	require.Equal(s.t, uint64(2), emptyVals)
	require.Equal(s.t, []string{"n1", "n2", "n3"}, notes)

	env.Cancel(ctx)
	RequireEnvCanceled(s.t, env)
}

// TestTableLevelResyncSkipsPendingBatches pauses a mirror while normalize of the resynced table is stuck,
// so it has synced but not normalized batches both in the raw table and still in S3 stages. After the
// resync those batches must not be normalized into the new table, but still be normalized into the
// other table.
func (s APITestSuite) TestTableLevelResyncSkipsPendingBatches() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("test uses a SQL source")
	}
	if s.ch.cluster {
		s.t.Skip("slow materialized view helper is not cluster-aware")
	}

	ctx := s.t.Context()
	resyncSource := AttachSchema(s, "table_resync_pending_a")
	retainedSource := AttachSchema(s, "table_resync_pending_b")
	resyncDestination := AddSuffix(s, "table_resync_pending_a")
	retainedDestination := AddSuffix(s, "table_resync_pending_b")
	for _, table := range []string{resyncSource, retainedSource} {
		require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", table)))
		require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s(id, val) VALUES (1, 'initial')", table)))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "table_level_resync_pending_" + s.suffix,
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: resyncSource, DestinationTableIdentifier: resyncDestination},
			{SourceTableIdentifier: retainedSource, DestinationTableIdentifier: retainedDestination},
		},
		Destination: s.ch.Peer().Name,
	}
	flowConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConfig.DoInitialSnapshot = true
	// one record per batch, so every insert below is its own batch
	flowConfig.MaxBatchSize = 1
	flowConfig.IdleTimeoutSeconds = 1

	response, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(ctx, s.catalog, tc, flowConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table-resync mirror to enter CDC", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	EnvWaitForEqualTablesWithNames(env, s.ch, "initial resynced table", "table_resync_pending_a", resyncDestination, "id,val")
	EnvWaitForEqualTablesWithNames(env, s.ch, "initial retained table", "table_resync_pending_b", retainedDestination, "id,val")

	ch, err := connclickhouse.Connect(ctx, nil, s.ch.Peer().GetClickhouseConfig())
	require.NoError(s.t, err)
	defer ch.Close()

	getBatchIDs := func() (int64, int64) {
		var syncBatchID, normalizeBatchID pgtype.Int8
		require.NoError(s.t, s.catalog.QueryRow(ctx,
			"SELECT sync_batch_id, normalize_batch_id FROM metadata_last_sync_state WHERE job_name = $1",
			flowConfig.FlowJobName,
		).Scan(&syncBatchID, &normalizeBatchID))
		return syncBatchID.Int64, normalizeBatchID.Int64
	}
	rawTable := s.ch.connector.GetRawTableName(flowConfig.FlowJobName)
	countRawRows := func(maxBatchID int64) uint64 {
		var count uint64
		require.NoError(s.t, ch.QueryRow(ctx, fmt.Sprintf(
			"SELECT count() FROM %s WHERE _peerdb_destination_table_name = %s AND _peerdb_batch_id <= %d",
			clickhouse.QuoteIdentifier(rawTable), clickhouse.QuoteLiteral(resyncDestination), maxBatchID,
		)).Scan(&count))
		return count
	}

	// Block normalize of the resynced table. The first batch is copied into the raw table before
	// normalize gets stuck on its INSERT, later batches stay in S3 stages.
	cleanupSlowInsert, err := s.ch.CreateSlowInsertViaMV(resyncDestination, 600)
	require.NoError(s.t, err)
	cleanupSlowInsertOnce := sync.OnceFunc(cleanupSlowInsert)
	defer cleanupSlowInsertOnce()

	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, val) VALUES (2, 'raw-table')", resyncSource)))
	EnvWaitFor(s.t, env, 3*time.Minute, "normalize insert into resynced table to be stuck", func() bool {
		var count uint64
		err := ch.QueryRow(ctx, fmt.Sprintf(
			`SELECT count() FROM system.processes WHERE current_database = currentDatabase() AND query ILIKE '%s'`,
			"INSERT INTO%"+resyncDestination+"%")).Scan(&count)
		return err == nil && count > 0
	})
	rawTableBatchID, _ := getBatchIDs()
	require.Equal(s.t, uint64(1), countRawRows(rawTableBatchID))

	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, val) VALUES (3, 's3-stage')", resyncSource)))
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, val) VALUES (2, 'pending')", retainedSource)))
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for batches synced after normalize got stuck", func() bool {
		syncBatchID, _ := getBatchIDs()
		return syncBatchID >= rawTableBatchID+2
	})

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause before table resync", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	cleanupSlowInsertOnce()
	syncBatchAtPause, normalizeBatchAtPause := getBatchIDs()
	require.Less(s.t, normalizeBatchAtPause, syncBatchAtPause, "mirror must be paused with pending batches")

	_, err = s.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					ResyncTables: []*protos.TableMapping{proto.CloneOf(flowConfig.TableMappings[0])},
				},
			},
		},
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for table-level resync to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Normalize only runs after a new batch is synced, which also normalizes the pending batches.
	require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s(id, val) VALUES (4, 'after-resync')", resyncSource)))
	EnvWaitFor(s.t, env, 5*time.Minute, "wait for pending batches to be normalized", func() bool {
		_, normalizeBatchID := getBatchIDs()
		return normalizeBatchID > syncBatchAtPause
	})
	EnvWaitForEqualTablesWithNames(env, s.ch, "resynced table after resync", "table_resync_pending_a", resyncDestination, "id,val")
	EnvWaitForEqualTablesWithNames(env, s.ch, "retained table after resync", "table_resync_pending_b", retainedDestination, "id,val")

	// Snapshot rows have _peerdb_version 0, normalized CDC rows have their commit timestamp. Rows 2 and 3
	// must only come from the resync snapshot, not from the pending batches; row 4 comes from CDC.
	var pendingRowsNormalized, cdcRowsNormalized uint64
	require.NoError(s.t, ch.QueryRow(ctx, fmt.Sprintf(
		"SELECT countIf(_peerdb_version > 0 AND id < 4), countIf(_peerdb_version > 0 AND id = 4) FROM %s FINAL",
		clickhouse.QuoteIdentifier(resyncDestination))).Scan(&pendingRowsNormalized, &cdcRowsNormalized))
	require.Zero(s.t, pendingRowsNormalized, "pending batches must not be normalized into the resynced table")
	require.Equal(s.t, uint64(1), cdcRowsNormalized, "CDC after the resync must be normalized into the resynced table")
	require.Zero(s.t, countRawRows(rawTableBatchID), "pending raw rows of the resynced table must be removed")

	env.Cancel(ctx)
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestResyncSourceTableMissing() {
	tableNames := []string{"missing_src_a", "missing_src_b"}
	qualifiedSourceTables := []string{AttachSchema(s, tableNames[0]), AttachSchema(s, tableNames[1])}
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		for _, qt := range qualifiedSourceTables {
			require.NoError(s.t, s.source.Exec(s.t.Context(),
				fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", qt)))
			require.NoError(s.t, s.source.Exec(s.t.Context(),
				fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", qt)))
		}
		cols = "id,val"
	case *MongoSource:
		for _, tn := range tableNames {
			res, err := s.Source().(*MongoSource).AdminClient().
				Database(Schema(s)).Collection(tn).
				InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
			require.NoError(s.t, err)
			require.True(s.t, res.Acknowledged)
		}
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "resync_missing_" + s.suffix,
		TableNameMapping: map[string]string{
			qualifiedSourceTables[0]: tableNames[0],
			qualifiedSourceTables[1]: tableNames[1],
		},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	for _, tn := range tableNames {
		RequireEqualTables(s.ch, tn, cols)
	}

	switch src := s.source.(type) {
	case *PostgresSource, *MySqlSource:
		for _, qt := range qualifiedSourceTables {
			require.NoError(s.t, s.source.Exec(s.t.Context(), "DROP TABLE "+qt))
		}
	case *MongoSource:
		for _, tn := range tableNames {
			require.NoError(s.t, src.AdminClient().Database(Schema(s)).Collection(tn).Drop(s.t.Context()))
		}
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.Error(s.t, err)

	// Shape of the error on the wire (see AIP-193, https://google.aip.dev/193):
	//   status.Code = FailedPrecondition
	//   status.Details = [
	//     google.rpc.ErrorInfo{
	//       Domain: "peerdb.io", Reason: "SOURCE_TABLE_MISSING",
	//     },
	//     google.rpc.PreconditionFailure{
	//       Violations: [
	//         {Type: "SOURCE_TABLE_MISSING", Subject: "<schema>.<tableA>", Description: "..."},
	//         {Type: "SOURCE_TABLE_MISSING", Subject: "<schema>.<tableB>", Description: "..."},
	//       ],
	//     },
	//   ]
	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error, got %T: %v", err, err)
	require.Equal(s.t, codes.FailedPrecondition, st.Code(), "expected FailedPrecondition, got %s", st.Code())

	var hasSourceTableMissing bool
	var violations []*errdetails.PreconditionFailure_Violation
	for _, d := range st.Details() {
		switch detail := d.(type) {
		case *errdetails.ErrorInfo:
			if detail.Domain == common.ErrorInfoDomain && detail.Reason == common.ErrorInfoReasonSourceTableMissing {
				hasSourceTableMissing = true
			}
		case *errdetails.PreconditionFailure:
			violations = append(violations, detail.Violations...)
		}
	}
	require.True(s.t, hasSourceTableMissing, "expected SourceTableMissing ErrorInfo detail in status")
	require.Len(s.t, violations, len(tableNames), "expected one PreconditionFailure violation per dropped table")
	gotSubjects := make([]string, len(violations))
	for i, v := range violations {
		require.Equal(s.t, common.ErrorInfoReasonSourceTableMissing, v.Type)
		gotSubjects[i] = v.Subject
	}
	wantSubjects := make([]string, len(tableNames))
	for i, tn := range tableNames {
		wantSubjects[i] = fmt.Sprintf("%s.%s", Schema(s), tn)
	}
	require.ElementsMatch(s.t, wantSubjects, gotSubjects)
}

func (s APITestSuite) TestResyncTablesNotInPublication() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only for PostgreSQL (publications are PG-specific)")
	}

	tableNames := []string{"resync_pub_a", "resync_pub_b"}
	qualifiedSourceTables := []string{AttachSchema(s, tableNames[0]), AttachSchema(s, tableNames[1])}
	for _, qt := range qualifiedSourceTables {
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", qt)))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", qt)))
	}

	pubName := "pub_resync_" + s.suffix
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, %s", pubName, qualifiedSourceTables[0], qualifiedSourceTables[1])))
	s.t.Cleanup(func() {
		_ = s.source.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+pubName)
	})

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "resync_not_in_pub_" + s.suffix,
		TableNameMapping: map[string]string{
			qualifiedSourceTables[0]: tableNames[0],
			qualifiedSourceTables[1]: tableNames[1],
		},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.PublicationName = pubName

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	for _, tn := range tableNames {
		EnvWaitForCount(env, s.ch, "initial snapshot", tn, "id,val", 1)
	}
	EnvWaitFor(s.t, env, 3*time.Minute, "flow running", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	for _, qt := range qualifiedSourceTables {
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("ALTER PUBLICATION %s DROP TABLE %s", pubName, qt)))
	}

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.Error(s.t, err)

	// Shape of the error on the wire:
	//   status.Code = FailedPrecondition
	//   status.Details = [
	//     google.rpc.ErrorInfo{
	//       Domain: "peerdb.io", Reason: "TABLES_NOT_IN_PUBLICATION",
	//       Metadata: {"publication": "<pubName>"},
	//     },
	//     google.rpc.PreconditionFailure{
	//       Violations: [
	//         {Type: "TABLES_NOT_IN_PUBLICATION", Subject: "<schema>.<tableA>", Description: "..."},
	//         {Type: "TABLES_NOT_IN_PUBLICATION", Subject: "<schema>.<tableB>", Description: "..."},
	//       ],
	//     },
	//   ]
	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected gRPC status error, got %T: %v", err, err)
	require.Equal(s.t, codes.FailedPrecondition, st.Code(), "expected FailedPrecondition, got %s", st.Code())

	var gotReason, gotPublication string
	var violations []*errdetails.PreconditionFailure_Violation
	for _, d := range st.Details() {
		switch detail := d.(type) {
		case *errdetails.ErrorInfo:
			if detail.Domain == common.ErrorInfoDomain {
				gotReason = detail.Reason
				gotPublication = detail.Metadata[common.ErrorMetadataPublication]
			}
		case *errdetails.PreconditionFailure:
			violations = append(violations, detail.Violations...)
		}
	}
	require.Equal(s.t, common.ErrorInfoReasonTablesNotInPublication, gotReason)
	require.Equal(s.t, pubName, gotPublication)
	require.Len(s.t, violations, len(tableNames))
	gotSubjects := make([]string, len(violations))
	for i, v := range violations {
		require.Equal(s.t, common.ErrorInfoReasonTablesNotInPublication, v.Type)
		gotSubjects[i] = v.Subject
	}
	wantSubjects := make([]string, len(tableNames))
	for i, tn := range tableNames {
		wantSubjects[i] = fmt.Sprintf("%s.%s", Schema(s), tn)
	}
	require.ElementsMatch(s.t, wantSubjects, gotSubjects)

	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestResyncFailed() {
	pgSource, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL")
	}

	srcTableName := "resync_failed"
	dstTableName := "resync_failed_" + s.suffix
	cols := "id,val"

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, srcTableName))))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, srcTableName))))

	err := s.ch.CreateRMTTable(dstTableName, []TestClickHouseColumn{
		{Name: "id", Type: "Int64"},
		{Name: "val", Type: "String"},
		{Name: "_peerdb_is_deleted", Type: "Int8"},
		{Name: "_peerdb_version", Type: "Int64"},
		{Name: "_peerdb_synced_at", Type: "DateTime64(9)"},
	}, "id")
	require.NoError(s.t, err)
	mvManager := s.ch.NewMVManager(dstTableName, s.suffix)
	err = mvManager.CreateBadMV(s.t.Context())
	require.NoError(s.t, err)

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "resync_failed_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, srcTableName): dstTableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	EnvWaitFor(s.t, env, 5*time.Minute, "wait for MV error messages", func() bool {
		count, err := GetLogCount(
			s.t.Context(), s.catalog, flowConnConfig.FlowJobName, "error",
			fmt.Sprintf("while pushing to view %s.%s", s.ch.connector.Config.Database, mvManager.mvName),
		)
		return err == nil && count > 0
	})

	_, err = pgSource.PostgresConnector.Conn().Exec(s.t.Context(),
		`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'peerdb' AND query LIKE $1`,
		"%"+s.suffix+"%")
	require.NoError(s.t, err)

	// Use a dedicated connection with a different application_name to avoid being killed
	// by the pg_terminate_backend above, which targets application_name = 'peerdb'
	catalogConnStr := internal.GetCatalogConnectionStringFromEnv(s.t.Context())
	statusConnConfig, err := pgx.ParseConfig(catalogConnStr)
	require.NoError(s.t, err)
	statusConnConfig.RuntimeParams["application_name"] = "catalog_test_access"
	statusConn, err := pgx.ConnectConfig(s.t.Context(), statusConnConfig)
	require.NoError(s.t, err)
	defer statusConn.Close(s.t.Context())

	EnvWaitFor(s.t, env, 3*time.Minute, "wait for failed", func() bool {
		var flowStatus protos.FlowStatus
		// This is the only test not using `GetFlowStatus` because that method
		// will use a PG connection pool that has the `application_name` set to 'peerdb' because
		// this is an internal method and initializes the connection assuming it is being called from PeerDB service
		// rather than test code.
		//
		// In CI, the catalog DB is the same as the source DB (Postgres), so the pg_terminate_backend call above will
		// kill all connections with application_name 'peerdb', including those from the connection pool used by GetFlowStatus.
		// This generated a race condition between the backend termination and the test finalization that
		// is removed by initializing a dedicated connection with a different application_name that is not killed by
		// the query above thanks to the filter condition `application_name == 'peerdb'`.
		err := statusConn.QueryRow(
			s.t.Context(), "SELECT status FROM flows WHERE workflow_id = $1", env.GetID(),
		).Scan(&flowStatus)
		return err == nil && flowStatus == protos.FlowStatus_STATUS_FAILED
	})

	err = mvManager.DropBadMV(s.t.Context())
	require.NoError(s.t, err)

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (2,'second')", AttachSchema(s, srcTableName))))

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
	})
	require.NoError(s.t, err)

	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	EnvWaitForCount(env, s.ch, "resync should have 2 rows", dstTableName, cols, 2)

	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestDropCompleted() {
	tableName := "valid"
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection(tableName).
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "drop_completed_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	RequireEqualTables(s.ch, tableName, cols)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, time.Minute, "wait for avro stage dropped", func() bool {
		var workflowID string
		err := s.catalog.QueryRow(
			s.t.Context(), "SELECT avro_file FROM ch_s3_stage WHERE flow_job_name = $1", flowConnConfig.FlowJobName,
		).Scan(&workflowID)
		return errors.Is(err, pgx.ErrNoRows)
	})
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

// drop on completed mirror doesn't access peers, so should still drop immediately
func (s APITestSuite) TestDropCompletedAndUnavailable() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	suffix := "drop_unavailable_" + s.suffix
	proxyConfig := internal.GetAncillaryPostgresConfigFromEnv()
	pgWithProxy, proxy, err := SetupPostgresWithToxiproxy(s.t, suffix, 9903)
	require.NoError(s.t, err)
	defer func() {
		if err := cleanPostgres(s.t.Context(), s.pg.Conn(), suffix); err != nil {
			s.t.Logf("failed to clean proxy schema: %v", err)
		}
		require.NoError(s.t, proxy.Delete())
	}()

	require.NoError(s.t, pgWithProxy.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "valid"))))
	require.NoError(s.t, pgWithProxy.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "valid"))))

	// Create peer for the proxy connection
	proxyConfig.Port = uint32(9903)
	proxyPeer := &protos.Peer{
		Name: "proxy_postgres_" + suffix,
		Type: protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{
			PostgresConfig: proxyConfig,
		},
	}
	CreatePeer(s.t, proxyPeer)
	defer func() {
		_, _ = s.DropPeer(s.t.Context(), &protos.DropPeerRequest{PeerName: proxyPeer.Name})
	}()

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "concurrent_toxi_" + suffix,
		TableNameMapping: map[string]string{
			AttachSchema(s, "valid"): "valid",
		},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SourceName = proxyPeer.Name

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	RequireEqualTables(s.ch, "valid", "id,val")
	require.NoError(s.t, proxy.Disable())

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, time.Minute, "wait for avro stage dropped", func() bool {
		var workflowID string
		err := s.catalog.QueryRow(
			s.t.Context(), "SELECT avro_file FROM ch_s3_stage WHERE flow_job_name = $1", flowConnConfig.FlowJobName,
		).Scan(&workflowID)
		return errors.Is(err, pgx.ErrNoRows)
	})
	s.waitForFlowDropped(env, flowConnConfig.FlowJobName)
}

func (s APITestSuite) TestEditTablesBeforeResync() {
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "original"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "added"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "original"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "added"))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("original").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		res, err = s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("added").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "edit_tables_before_resync_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "original"): "original"},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for initial load to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	RequireEqualTables(s.ch, "original", cols)

	// pause the mirror
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause for add table", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					AdditionalTables: []*protos.TableMapping{
						{
							SourceTableIdentifier:      AttachSchema(s, "added"),
							DestinationTableIdentifier: "added",
						},
					},
				},
			},
		},
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table addition to finish", func() bool {
		valid, err := s.checkCatalogTableMapping(s.t.Context(), flowConnConfig.FlowJobName, []string{
			AttachSchema(s, "added"),
			AttachSchema(s, "original"),
		})
		if err != nil {
			return false
		}

		return valid && env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	RequireEqualTables(s.ch, "added", cols)

	// Check initial load stats
	initialLoadClientFacingDataAfterAddTable, err := s.InitialLoadSummary(s.t.Context(), &protos.InitialLoadSummaryRequest{
		ParentMirrorName: flowConnConfig.FlowJobName,
	})
	require.NoError(s.t, err)
	require.Len(s.t, initialLoadClientFacingDataAfterAddTable.TableSummaries, 2)

	// Test CDC
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'added_table_cdc')", AttachSchema(s, "added"))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("added").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "added_table_cdc"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	s.checkMetadataLastSyncStateValues(env, flowConnConfig, "cdc after add table", 1, 1)
	RequireEqualTables(s.ch, "added", cols)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause for remove table", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					RemovedTables: []*protos.TableMapping{
						{
							SourceTableIdentifier:      AttachSchema(s, "original"),
							DestinationTableIdentifier: "original",
						},
					},
				},
			},
		},
	})
	require.NoError(s.t, err)

	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table removal to finish", func() bool {
		valid, err := s.checkCatalogTableMapping(s.t.Context(), flowConnConfig.FlowJobName, []string{
			AttachSchema(s, "added"),
		})
		if err != nil {
			return false
		}

		return valid && env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	if _, ok := s.source.Connector().(*connpostgres.PostgresConnector); ok {
		s.waitForActiveSlotForPostgresMirror(env, flowConnConfig.FlowJobName)
	}

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause after table removal", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (3,'resync')", AttachSchema(s, "added"))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("added").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 3}, bson.E{Key: "val", Value: "resync"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RESYNC,
		DropMirrorStats:    true,
	})
	require.NoError(s.t, err)
	newEnv, newErr := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, newErr)
	// test resync initial load
	EnvWaitForEqualTables(newEnv, s.ch, "resync", "added", cols)
	EnvWaitFor(s.t, newEnv, 3*time.Minute, "wait for resynced mirror to be in cdc", func() bool {
		return newEnv.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	initialLoadClientFacingDataAfterResync, err := s.InitialLoadSummary(s.t.Context(), &protos.InitialLoadSummaryRequest{
		ParentMirrorName: flowConnConfig.FlowJobName,
	})
	require.NoError(s.t, err)
	require.Len(s.t, initialLoadClientFacingDataAfterResync.TableSummaries, 1)
	require.Equal(s.t, "added_resync", initialLoadClientFacingDataAfterResync.TableSummaries[0].TableName)

	// Test resync CDC
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (4,'cdc_after_resync')", AttachSchema(s, "added"))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("added").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 4}, bson.E{Key: "val", Value: "cdc_after_resync"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	s.checkMetadataLastSyncStateValues(newEnv, flowConnConfig, "cdc after resync", 1, 1)
	EnvWaitForEqualTables(newEnv, s.ch, "resync after normalize", "added", cols)
	newEnv.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, newEnv)
}

func (s APITestSuite) TestAlertConfig() {
	// findSlackConfig locates the config by id and returns its parsed auth_token
	// and channel_ids, so tests can assert the secret is redacted on read.
	//nolint:nonamedreturns
	findSlackConfig := func(configs []*protos.AlertConfig, id int32) (authToken string, channelIDs []string, found bool) {
		for _, config := range configs {
			if config.Id != id || config.ServiceType != "slack" {
				continue
			}
			var parsed struct {
				AuthToken  string   `json:"auth_token"`
				ChannelIDs []string `json:"channel_ids"`
			}
			require.NoError(s.t, json.Unmarshal([]byte(config.ServiceConfig), &parsed))
			return parsed.AuthToken, parsed.ChannelIDs, true
		}
		return "", nil, false
	}

	create, err := s.PostAlertConfig(s.t.Context(), &protos.PostAlertConfigRequest{
		Config: &protos.AlertConfig{
			Id:              -1,
			ServiceType:     "slack",
			ServiceConfig:   `{"auth_token":"xoxb-secret-token","channel_ids":["C123"]}`,
			AlertForMirrors: []string{"mirror"},
		},
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, create)
	getCreate, err := s.GetAlertConfigs(s.t.Context(), &protos.GetAlertConfigsRequest{})
	require.NoError(s.t, err)
	require.NotNil(s.t, getCreate)
	authToken, channelIDs, found := findSlackConfig(getCreate.Configs, create.Id)
	require.True(s.t, found)
	require.Empty(s.t, authToken, "auth_token must be redacted in API responses")
	require.Equal(s.t, []string{"C123"}, channelIDs)

	update, err := s.PostAlertConfig(s.t.Context(), &protos.PostAlertConfigRequest{
		Config: &protos.AlertConfig{
			Id:              create.Id,
			ServiceType:     "slack",
			ServiceConfig:   `{"auth_token":"xoxb-rotated-token","channel_ids":["C456"]}`,
			AlertForMirrors: []string{"mirror"},
		},
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, update)
	getUpdate, err := s.GetAlertConfigs(s.t.Context(), &protos.GetAlertConfigsRequest{})
	require.NoError(s.t, err)
	require.NotNil(s.t, getUpdate)
	authToken, channelIDs, found = findSlackConfig(getUpdate.Configs, create.Id)
	require.True(s.t, found)
	require.Empty(s.t, authToken, "auth_token must be redacted in API responses")
	require.Equal(s.t, []string{"C456"}, channelIDs)

	del, err := s.DeleteAlertConfig(s.t.Context(), &protos.DeleteAlertConfigRequest{Id: create.Id})
	require.NoError(s.t, err)
	require.NotNil(s.t, del)
	getDelete, err := s.GetAlertConfigs(s.t.Context(), &protos.GetAlertConfigsRequest{})
	require.NoError(s.t, err)
	require.NotNil(s.t, getDelete)
	require.False(s.t, slices.ContainsFunc(getDelete.Configs, func(config *protos.AlertConfig) bool {
		return config.Id == create.Id
	}))
}

func (s APITestSuite) TestTotalRowsSyncedByMirror() {
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "table1"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "table2"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "table1"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "table2"))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("table1").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		res, err = s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("table2").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "test_total_rows_synced_mirror" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "table1"): "table1", AttachSchema(s, "table2"): "table2"},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for initial load to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	// test initial load
	RequireEqualTables(s.ch, "table1", cols)
	RequireEqualTables(s.ch, "table2", cols)

	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'second')", AttachSchema(s, "table1"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'second')", AttachSchema(s, "table2"))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("table1").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "second"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		res, err = s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("table2").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "second"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	// test cdc
	EnvWaitForEqualTables(env, s.ch, "cdc equal", "table1", cols)
	EnvWaitForEqualTables(env, s.ch, "cdc equal", "table2", cols)

	// check total rows synced
	mirrorTotalRowsSynced, err := s.TotalRowsSyncedByMirror(s.t.Context(), &protos.TotalRowsSyncedByMirrorRequest{
		FlowJobName: flowConnConfig.FlowJobName,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, mirrorTotalRowsSynced)
	require.Equal(s.t, int64(2), mirrorTotalRowsSynced.TotalCountCDC)
	require.Equal(s.t, int64(2), mirrorTotalRowsSynced.TotalCountInitialLoad)
	require.Equal(s.t, int64(4), mirrorTotalRowsSynced.TotalCount)

	// check initial load NumRowsSynced via mirror status API
	statusResponse, err := s.MirrorStatus(s.t.Context(), &protos.MirrorStatusRequest{
		FlowJobName:     flowConnConfig.FlowJobName,
		IncludeFlowInfo: true,
	})
	require.NoError(s.t, err)
	cdcStatus := statusResponse.GetCdcStatus()
	require.NotNil(s.t, cdcStatus)
	require.NotNil(s.t, cdcStatus.SnapshotStatus)
	var initialLoadRowsSynced int64
	for _, clone := range cdcStatus.SnapshotStatus.Clones {
		initialLoadRowsSynced += clone.NumRowsSynced
	}
	require.Equal(s.t, int64(2), initialLoadRowsSynced)

	// exclusion params keep table mappings while dropping history
	leanStatusResponse, err := s.MirrorStatus(s.t.Context(), &protos.MirrorStatusRequest{
		FlowJobName:           flowConnConfig.FlowJobName,
		IncludeFlowInfo:       true,
		ExcludeBatches:        true,
		ExcludeSnapshotStatus: true,
	})
	require.NoError(s.t, err)
	leanCdcStatus := leanStatusResponse.GetCdcStatus()
	require.NotNil(s.t, leanCdcStatus)
	require.Nil(s.t, leanCdcStatus.SnapshotStatus)
	require.Empty(s.t, leanCdcStatus.CdcBatches)
	require.Len(s.t, leanCdcStatus.Config.TableMappings, 2)

	// check table stats cdc
	tableStats, err := s.CDCTableTotalCounts(s.t.Context(), &protos.CDCTableTotalCountsRequest{
		FlowJobName: flowConnConfig.FlowJobName,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, tableStats)
	require.Len(s.t, tableStats.TablesData, 2)
	require.Equal(s.t, int64(1), tableStats.TablesData[0].Counts.InsertsCount)
	require.Equal(s.t, int64(1), tableStats.TablesData[1].Counts.InsertsCount)

	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestSettings() {
	newValue := "90"
	firstResponse, err := s.GetDynamicSettings(s.t.Context(), &protos.GetDynamicSettingsRequest{})
	require.NoError(s.t, err)
	require.NotNil(s.t, firstResponse)
	require.True(s.t, slices.EqualFunc(firstResponse.Settings, internal.DynamicSettings[:],
		func(x *protos.DynamicSetting, y *protos.DynamicSetting) bool {
			return x.Name == y.Name &&
				x.DefaultValue == y.DefaultValue &&
				x.Description == y.Description &&
				x.ValueType == y.ValueType &&
				x.ApplyMode == y.ApplyMode &&
				x.TargetForSetting == y.TargetForSetting
		}))

	postResponse, err := s.PostDynamicSetting(s.t.Context(), &protos.PostDynamicSettingRequest{
		Name:  "PEERDB_PKM_EMPTY_BATCH_THROTTLE_THRESHOLD_SECONDS",
		Value: &newValue,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, postResponse)

	secondResponse, err := s.GetDynamicSettings(s.t.Context(), &protos.GetDynamicSettingsRequest{})
	require.NoError(s.t, err)
	require.NotNil(s.t, secondResponse)
	require.True(s.t, slices.ContainsFunc(secondResponse.Settings, func(x *protos.DynamicSetting) bool {
		return x.Name == "PEERDB_PKM_EMPTY_BATCH_THROTTLE_THRESHOLD_SECONDS" && x.Value != nil && *x.Value == newValue
	}))
}

func (s APITestSuite) TestQRep() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("QRepFlowWorkFlow is not implemented for MongoDB")
	}

	peerType, err := s.GetPeerType(s.t.Context(), &protos.PeerInfoRequest{
		PeerName: s.source.GeneratePeer(s.t).Name,
	})
	require.NoError(s.t, err)
	tableName := AddSuffix(s, "qrepapi")
	schemaQualified := AttachSchema(s, tableName)
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", schemaQualified)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", schemaQualified)))

	flowName := fmt.Sprintf("qrepapiflow_%s_%s", peerType.PeerType, s.suffix)
	qrepConfig := CreateQRepWorkflowConfig(
		s.t,
		flowName,
		schemaQualified,
		tableName,
		fmt.Sprintf("SELECT * FROM %s WHERE id BETWEEN {{.start}} AND {{.end}}", schemaQualified),
		s.ch.Peer().Name,
		"",
		true,
		"",
		"",
	)
	qrepConfig.SourceName = s.source.GeneratePeer(s.t).Name
	qrepConfig.WatermarkColumn = "id"
	qrepConfig.InitialCopyOnly = false
	qrepConfig.WaitBetweenBatchesSeconds = 5
	qrepConfig.NumRowsPerPartition = 1
	_, err = s.CreateQRepFlow(s.t.Context(), &protos.CreateQRepFlowRequest{
		QrepConfig: qrepConfig,
	})
	require.NoError(s.t, err)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, qrepConfig.FlowJobName)
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "qrep initial load", tableName, "id,val")

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (2,'second')", schemaQualified)))

	EnvWaitForEqualTables(env, s.ch, "insert post qrep initial load", tableName, "id,val")
	statusResponse, err := s.MirrorStatus(s.t.Context(), &protos.MirrorStatusRequest{
		FlowJobName:     qrepConfig.FlowJobName,
		IncludeFlowInfo: true,
		ExcludeBatches:  false,
	})
	require.NoError(s.t, err)
	qStatus := statusResponse.GetQrepStatus()
	require.NotNil(s.t, qStatus)
	require.Len(s.t, qStatus.Partitions, 2)

	var totalRowsSynced int64
	for _, p := range qStatus.Partitions {
		require.Positive(s.t, p.RowsSynced, "each partition should have rows_synced > 0")
		totalRowsSynced += p.RowsSynced
	}
	require.Equal(s.t, int64(2), totalRowsSynced)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        qrepConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, qrepConfig.FlowJobName)
}

func (s APITestSuite) TestDropQRep() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("QRepFlowWorkFlow is not implemented for MongoDB")
	}

	peerType, err := s.GetPeerType(s.t.Context(), &protos.PeerInfoRequest{
		PeerName: s.source.GeneratePeer(s.t).Name,
	})
	require.NoError(s.t, err)
	tableName := AddSuffix(s, "dropqrep")
	schemaQualified := AttachSchema(s, tableName)
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", schemaQualified)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", schemaQualified)))

	flowName := fmt.Sprintf("dropqrepflow_%s_%s", peerType.PeerType, s.suffix)
	qrepConfig := CreateQRepWorkflowConfig(
		s.t,
		flowName,
		schemaQualified,
		tableName,
		fmt.Sprintf("SELECT * FROM %s WHERE id BETWEEN {{.start}} AND {{.end}}", schemaQualified),
		s.ch.Peer().Name,
		"",
		true,
		"",
		"",
	)
	qrepConfig.SourceName = s.source.GeneratePeer(s.t).Name
	qrepConfig.WatermarkColumn = "id"
	qrepConfig.InitialCopyOnly = false
	qrepConfig.WaitBetweenBatchesSeconds = 5
	qrepConfig.NumRowsPerPartition = 1
	_, err = s.CreateQRepFlow(s.t.Context(), &protos.CreateQRepFlowRequest{
		QrepConfig: qrepConfig,
	})
	require.NoError(s.t, err)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, qrepConfig.FlowJobName)
	require.NoError(s.t, err)

	EnvWaitForEqualTables(env, s.ch, "qrep initial load", tableName, "id,val")

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        qrepConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for qrep flow dropped", func() bool {
		var workflowID string
		err := s.catalog.QueryRow(
			s.t.Context(), "select workflow_id from flows where name = $1", qrepConfig.FlowJobName,
		).Scan(&workflowID)
		return errors.Is(err, pgx.ErrNoRows)
	})
}

// CREATE MIRROR in nexus stores a QRep mirror in the catalog before it asks the flow API to start it
func (s APITestSuite) TestQRepStartsMirrorStoredByNexus() {
	if _, ok := s.source.(*MongoSource); ok {
		s.t.Skip("QRepFlowWorkFlow is not implemented for MongoDB")
	}

	peerType, err := s.GetPeerType(s.t.Context(), &protos.PeerInfoRequest{
		PeerName: s.source.GeneratePeer(s.t).Name,
	})
	require.NoError(s.t, err)
	tableName := AddSuffix(s, "nexusqrep")
	schemaQualified := AttachSchema(s, tableName)
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", schemaQualified)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", schemaQualified)))

	flowName := fmt.Sprintf("nexusqrepflow_%s_%s", peerType.PeerType, s.suffix)
	qrepConfig := CreateQRepWorkflowConfig(
		s.t,
		flowName,
		schemaQualified,
		tableName,
		fmt.Sprintf("SELECT * FROM %s WHERE id BETWEEN {{.start}} AND {{.end}}", schemaQualified),
		s.ch.Peer().Name,
		"",
		true,
		"",
		"",
	)
	qrepConfig.SourceName = s.source.GeneratePeer(s.t).Name
	qrepConfig.WatermarkColumn = "id"
	qrepConfig.InitialCopyOnly = false
	qrepConfig.WaitBetweenBatchesSeconds = 5
	qrepConfig.NumRowsPerPartition = 1

	// the row that create_qrep_flow_job_entry in nexus/catalog inserts
	_, err = s.catalog.Exec(s.t.Context(), `
		INSERT INTO flows (name, source_peer, destination_peer, description, query_string, flow_metadata)
		VALUES ($1, (SELECT id FROM peers WHERE name = $2), (SELECT id FROM peers WHERE name = $3), '', $4, '{}')
	`, flowName, qrepConfig.SourceName, qrepConfig.DestinationName, qrepConfig.Query)
	require.NoError(s.t, err)
	s.t.Cleanup(func() {
		_, _ = s.catalog.Exec(context.Background(), "DELETE FROM flows WHERE name = $1", flowName)
	})

	// a different mirror under the same name must not take over the stored one
	query := qrepConfig.Query
	qrepConfig.Query = query + " AND val IS NOT NULL"
	_, err = s.CreateQRepFlow(s.t.Context(), &protos.CreateQRepFlowRequest{QrepConfig: qrepConfig})
	require.Equal(s.t, codes.AlreadyExists, status.Code(err), "unexpected error: %v", err)
	qrepConfig.Query = query

	response, err := s.CreateQRepFlow(s.t.Context(), &protos.CreateQRepFlowRequest{QrepConfig: qrepConfig})
	require.NoError(s.t, err)

	var workflowID string
	var flowStatus int32
	var configBytes []byte
	require.NoError(s.t, s.catalog.QueryRow(s.t.Context(),
		"SELECT workflow_id, status, config_proto FROM flows WHERE name = $1", flowName,
	).Scan(&workflowID, &flowStatus, &configBytes))
	require.Equal(s.t, response.WorkflowId, workflowID)
	require.Equal(s.t, int32(protos.FlowStatus_STATUS_RUNNING), flowStatus)
	var storedConfig protos.QRepConfig
	require.NoError(s.t, proto.Unmarshal(configBytes, &storedConfig))
	require.Equal(s.t, flowName, storedConfig.FlowJobName)
	require.Equal(s.t, query, storedConfig.Query)

	// once started, the mirror can't be started again
	_, err = s.CreateQRepFlow(s.t.Context(), &protos.CreateQRepFlowRequest{QrepConfig: qrepConfig})
	require.Equal(s.t, codes.AlreadyExists, status.Code(err), "unexpected error: %v", err)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowName)
	require.NoError(s.t, err)
	EnvWaitForEqualTables(env, s.ch, "qrep initial load", tableName, "id,val")

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
	s.waitForFlowDropped(env, flowName)
}

func (s APITestSuite) TestTableAdditionWithoutInitialLoad() {
	var cols string
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "original"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "added"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "original"))))
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, "added"))))
		cols = "id,val"
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("original").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		res, err = s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("added").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}, bson.E{Key: "val", Value: "first"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
		cols = fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "added_tables_no_initial_load_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "original"): "original"},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)
	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for initial load to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	RequireEqualTables(s.ch, "original", cols)
	// add table
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause for add table", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})
	addTable := func(mapping *protos.TableMapping) error {
		mapping.SourceTableIdentifier = AttachSchema(s, "added")
		mapping.DestinationTableIdentifier = "added"
		_, err := s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
			FlowJobName:        flowConnConfig.FlowJobName,
			RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
			FlowConfigUpdate: &protos.FlowConfigUpdate{
				Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
					CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
						AdditionalTables:                     []*protos.TableMapping{mapping},
						SkipInitialSnapshotForTableAdditions: true,
					},
				},
			},
		})
		return err
	}
	// Invalid table additions are rejected by the API and leave the mirror paused.
	for _, tc := range []struct {
		name     string
		mapping  *protos.TableMapping
		errorMsg string
	}{
		{
			name:     "column type with an extra column",
			mapping:  &protos.TableMapping{Columns: []*protos.ColumnSetting{{SourceName: "val", DestinationType: "String, extra String"}}},
			errorMsg: "column val: invalid column type",
		},
		{
			name:     "column type with a column option",
			mapping:  &protos.TableMapping{Columns: []*protos.ColumnSetting{{SourceName: "val", DestinationType: "String DEFAULT(1)"}}},
			errorMsg: "column val: invalid column type",
		},
		{
			name:     "partition expression closing the clause",
			mapping:  &protos.TableMapping{PartitionByExpr: "id) SETTINGS index_granularity = 1 --"},
			errorMsg: "partition_by_expr: invalid expression",
		},
		{
			name:     "sharding key with a string literal",
			mapping:  &protos.TableMapping{ShardingKey: "rand(), 'policy'"},
			errorMsg: "sharding_key: invalid expression",
		},
	} {
		err := addTable(tc.mapping)
		require.Equal(s.t, codes.InvalidArgument, status.Code(err), tc.name)
		require.ErrorContains(s.t, err, tc.errorMsg, tc.name)
		require.Equal(s.t, protos.FlowStatus_STATUS_PAUSED, env.GetFlowStatus(s.t), tc.name)
	}
	require.NoError(s.t, addTable(&protos.TableMapping{}))
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for table addition to finish", func() bool {
		valid, err := s.checkCatalogTableMapping(s.t.Context(), flowConnConfig.FlowJobName, []string{
			AttachSchema(s, "added"),
			AttachSchema(s, "original"),
		})
		if err != nil {
			return false
		}

		return valid && env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// No initial load should have happened for added table, so it should be empty on ClickHouse
	RequireEmptyDestinationTable(s.ch, "added", cols)

	// cdc should occur for added table still, so insert row into added table to test cdc
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("INSERT INTO %s(id, val) values (2,'second')", AttachSchema(s, "added"))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("added").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 2}, bson.E{Key: "val", Value: "second"}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	EnvWaitForCount(env, s.ch, "test cdc of cdc_only table addition", "added", cols, 1)

	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestTableAdditionOverPayloadLimit() {
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, "payload_limit"))))
	case *MongoSource:
		res, err := s.Source().(*MongoSource).AdminClient().
			Database(Schema(s)).Collection("payload_limit").
			InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: 1}}, options.InsertOne())
		require.NoError(s.t, err)
		require.True(s.t, res.Acknowledged)
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "added_tables_payload_limit_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, "payload_limit"): "payload_limit"},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)
	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for mirror to run", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(s.t, err)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for pause for add table", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
	})

	// enough tables to push the next run's workflow input over Temporal's 2MB payload limit;
	// the size check runs before the tables are validated, so they don't need to exist in db
	tablesToAdd := make([]*protos.TableMapping, 0, 20_000)
	for i := range 20_000 {
		tablesToAdd = append(tablesToAdd, &protos.TableMapping{
			SourceTableIdentifier:      AttachSchema(s, fmt.Sprintf("oversized_%05d", i)),
			DestinationTableIdentifier: fmt.Sprintf("oversized_%05d", i),
		})
	}
	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					AdditionalTables:                     tablesToAdd,
					SkipInitialSnapshotForTableAdditions: true,
				},
			},
		},
	})
	require.Equal(s.t, codes.InvalidArgument, status.Code(err))
	require.ErrorContains(s.t, err, "payload limit exceeded")
	require.Equal(s.t, protos.FlowStatus_STATUS_PAUSED, env.GetFlowStatus(s.t))

	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

// Simulate a mirror whose Temporal workflow no longer exists (e.g. completed or failed
// over 30 days ago and was already cleaned up).
func (s APITestSuite) TestDropMissing() {
	flowName := "test-drop-missing_" + s.suffix

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      flowName,
		TableNameMapping: map[string]string{AttachSchema(s, "drop_missing"): "drop_missing"},
		Destination:      s.ch.Peer().Name,
	}
	cfg := connectionGen.GenerateFlowConnectionConfigs(s)
	cfgBytes, err := proto.Marshal(pconv.FlowConnectionConfigsToCore(cfg))
	require.NoError(s.t, err)

	var sourcePeerID, destPeerID int32
	require.NoError(s.t, s.catalog.QueryRow(s.t.Context(),
		"select id from peers where name = $1", cfg.SourceName).Scan(&sourcePeerID))
	require.NoError(s.t, s.catalog.QueryRow(s.t.Context(),
		"select id from peers where name = $1", cfg.DestinationName).Scan(&destPeerID))

	_, err = s.catalog.Exec(s.t.Context(),
		"insert into flows (name,source_peer,destination_peer,workflow_id,config_proto,status) values ($1,$2,$3,$4,$5,$6)",
		flowName, sourcePeerID, destPeerID, flowName+"-missing-wf-id", cfgBytes, protos.FlowStatus_STATUS_COMPLETED,
	)
	require.NoError(s.t, err)

	_, err = s.FlowStateChange(s.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        flowName,
		RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING,
	})
	require.NoError(s.t, err)
}

func (s APITestSuite) TestCreateCDCFlowAttachConcurrentRequests() {
	// Test: two concurrent requests succeed
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	tableName := "concurrent_test"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "create_concurrent_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	// Two concurrent requests should succeed and return the same workflow ID
	var wg sync.WaitGroup
	var response1, response2 *protos.CreateCDCFlowResponse
	var err1, err2 error

	wg.Add(2)
	go func() {
		defer wg.Done()
		response1, err1 = s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
			ConnectionConfigs: flowConnConfig,
			AttachToExisting:  true,
		})
	}()
	go func() {
		defer wg.Done()
		response2, err2 = s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
			ConnectionConfigs: flowConnConfig,
			AttachToExisting:  true,
		})
	}()
	wg.Wait()

	require.NoError(s.t, err1)
	require.NoError(s.t, err2)
	require.NotNil(s.t, response1)
	require.NotNil(s.t, response2)
	require.Equal(s.t, response1.WorkflowId, response2.WorkflowId)

	// Verify workflow is actually running
	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for flow to be running", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Clean up
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestCreateCDCFlowAttachConcurrentRequestsToxi() {
	// Test: use Toxiproxy to ensure concurrent requests are truly concurrent

	// To run locally, requires toxiproxy running:
	// docker run -d \
	//   --name peerdb-toxiproxy \
	//   -p 18474:8474 \
	//   -p 9902:9902 \
	//   ghcr.io/shopify/toxiproxy:2.11.0

	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	// Setup PostgreSQL with Toxiproxy
	suffix := "race_" + s.suffix
	pgWithProxy, proxy, err := SetupPostgresWithToxiproxy(s.t, suffix, 9902)
	require.NoError(s.t, err)
	defer func() {
		pgWithProxy.Teardown(s.t, s.t.Context(), suffix)
		require.NoError(s.t, proxy.Delete())
	}()

	// Create table
	tableName := "toxiproxy_race_test"
	require.NoError(s.t, pgWithProxy.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE e2e_test_%s.%s(id int primary key, val text)", suffix, tableName)))

	// Create peer for the proxy connection
	proxyConfig := internal.GetAncillaryPostgresConfigFromEnv()
	proxyConfig.Port = uint32(9902)
	proxyPeer := &protos.Peer{
		Name: "proxy_postgres_" + suffix,
		Type: protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{
			PostgresConfig: proxyConfig,
		},
	}
	CreatePeer(s.t, proxyPeer)
	defer func() {
		_, _ = s.DropPeer(s.t.Context(), &protos.DropPeerRequest{PeerName: proxyPeer.Name})
	}()

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "concurrent_toxi_" + suffix,
		TableNameMapping: map[string]string{
			fmt.Sprintf("e2e_test_%s.%s", suffix, tableName): tableName,
		},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.SourceName = proxyPeer.Name

	// Add latency toxic to ensure concurrent execution
	const toxicDelay = 2 * time.Second
	toxic, err := proxy.AddToxic("latency", "latency", "downstream", 1.0, tp.Attributes{
		"latency": int(toxicDelay.Milliseconds()),
	})
	require.NoError(s.t, err)

	// Start concurrent requests
	var wg sync.WaitGroup
	var response1, response2 *protos.CreateCDCFlowResponse
	var err1, err2 error
	var duration1, duration2 time.Duration

	wg.Add(2)
	go func() {
		defer wg.Done()
		start := time.Now()
		response1, err1 = s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
			ConnectionConfigs: flowConnConfig,
			AttachToExisting:  true,
		})
		duration1 = time.Since(start)
	}()
	go func() {
		defer wg.Done()
		start := time.Now()
		response2, err2 = s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
			ConnectionConfigs: flowConnConfig,
			AttachToExisting:  true,
		})
		duration2 = time.Since(start)
	}()

	// Let goroutines start with toxic active
	time.Sleep(toxicDelay)

	// Remove toxic so requests can complete
	err = proxy.RemoveToxic(toxic.Name)
	require.NoError(s.t, err)

	wg.Wait()

	// Verify both requests were delayed by toxic
	require.Greater(s.t, duration1, toxicDelay)
	require.Greater(s.t, duration2, toxicDelay)

	// Verify both succeeded with same workflow ID
	require.NoError(s.t, err1)
	require.NoError(s.t, err2)
	require.NotNil(s.t, response1)
	require.NotNil(s.t, response2)
	require.Equal(s.t, response1.WorkflowId, response2.WorkflowId)

	// Verify workflow is actually running
	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for flow to be running", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Clean up
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestCreateCDCFlowAttachSequentialRequests() {
	// Test: two sequential requests succeed, same workflow is returned
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	tableName := "sequential_test"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) values (1,'first')", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "create_sequential_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	// First request
	response1, err1 := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err1)
	require.NotNil(s.t, response1)

	// Verify workflow is actually running
	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for flow to be running", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Second sequential request should return the same workflow ID
	response2, err2 := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err2)
	require.NotNil(s.t, response2)
	require.Equal(s.t, response1.WorkflowId, response2.WorkflowId)

	// Clean up
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestCreateCDCFlowAttachExternalFlowEntry() {
	// Test: create a flows entry from the outside (simulate a crash before the workflow is created), do a request, should succeed
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	tableName := "external_entry_test"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "create_external_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	// Simulate a crash: create flows entry without creating workflow
	sourcePeer := s.source.GeneratePeer(s.t)
	destPeer, err := s.GetPeerInfo(s.t.Context(), &protos.PeerInfoRequest{PeerName: s.ch.Peer().Name})
	require.NoError(s.t, err)

	var sourcePeerID, destPeerID int32
	require.NoError(s.t, s.catalog.QueryRow(s.t.Context(),
		"SELECT id FROM peers WHERE name = $1", sourcePeer.Name).Scan(&sourcePeerID))
	require.NoError(s.t, s.catalog.QueryRow(s.t.Context(),
		"SELECT id FROM peers WHERE name = $1", destPeer.Peer.Name).Scan(&destPeerID))

	cfgBytes, err := proto.Marshal(flowConnConfig)
	require.NoError(s.t, err)

	workflowID := flowConnConfig.FlowJobName + "-peerflow"
	_, err = s.catalog.Exec(s.t.Context(),
		`INSERT INTO flows (workflow_id, name, source_peer, destination_peer, config_proto, status,	description)
		VALUES ($1,$2,$3,$4,$5,$6,'gRPC')`,
		workflowID, flowConnConfig.FlowJobName, sourcePeerID, destPeerID, cfgBytes, protos.FlowStatus_STATUS_SETUP,
	)
	require.NoError(s.t, err)

	// Now call CreateCDCFlow - should start the workflow successfully
	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)
	require.Equal(s.t, workflowID, response.WorkflowId)

	// Verify workflow is created and running
	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for flow to be running", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Clean up
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestCreateCDCFlowAttachCanceledWorkflow() {
	// Test: when cdc flow workflow is failed/canceled, a new run can be created with the same workflow ID
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	tableName := "canceled_workflow_test"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "create_canceled_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	// First create a normal flow
	response1, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, response1)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)

	// Cancel the workflow to simulate failure
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)

	// Wait for workflow to be canceled
	var firstRunID string
	EnvWaitFor(s.t, env, 30*time.Second, "wait for workflow to be canceled", func() bool {
		desc, err := tc.DescribeWorkflow(s.t.Context(), response1.WorkflowId, "")
		if err != nil {
			return false
		}
		status := desc.RawResponse.GetWorkflowExecutionInfo().GetStatus()
		if status == enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
			firstRunID = desc.RawResponse.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			return true
		}
		return false
	})

	// Attempt to create again - should create a new workflow run with the same workflow ID
	response2, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, response2)
	require.Equal(s.t, response1.WorkflowId, response2.WorkflowId)

	// Verify a new workflow run was created (different run ID, status is RUNNING)
	desc, err := tc.DescribeWorkflow(s.t.Context(), response2.WorkflowId, "")
	require.NoError(s.t, err)
	require.Equal(s.t, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, desc.RawResponse.GetWorkflowExecutionInfo().GetStatus())
	require.NotEqual(s.t, firstRunID, desc.RawResponse.GetWorkflowExecutionInfo().GetExecution().GetRunId(),
		"should have created a new workflow run")

	// Clean up
	env, err = GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestCreateCDCFlowAttachIdempotentAfterContinueAsNew() {
	// Test: cdc flow workflow can continue-as-new and use the same id
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only testing with PostgreSQL")
	}

	tableName := "continue_as_new_test"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "create_continue_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	// First create a normal flow
	response1, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, response1)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	// Wait for flow to be running
	EnvWaitFor(s.t, env, 30*time.Second, "wait for flow to be running", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Check workflow executions - should have multiple due to continue-as-new during setup->running transition
	listReq := &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		Query:     fmt.Sprintf("WorkflowId = '%s'", response1.WorkflowId),
	}
	EnvWaitFor(s.t, env, time.Minute, "wait for continue-as-new", func() bool {
		listResp, err := tc.ListWorkflow(s.t.Context(), listReq)
		if err != nil {
			s.t.Log(err)
			return false
		}
		return len(listResp.Executions) > 1
	})

	// Call CreateCDCFlow again after continue-as-new - should return the same workflow ID
	response2, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{
		ConnectionConfigs: flowConnConfig,
		AttachToExisting:  true,
	})
	require.NoError(s.t, err)
	require.NotNil(s.t, response2)
	require.Equal(s.t, response1.WorkflowId, response2.WorkflowId, "Should return same workflow ID after continue-as-new")

	// Verify workflow is still running
	desc, err := tc.DescribeWorkflow(s.t.Context(), response2.WorkflowId, "")
	require.NoError(s.t, err)
	require.Equal(s.t, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, desc.RawResponse.GetWorkflowExecutionInfo().GetStatus())

	// Clean up
	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)
}

func (s APITestSuite) TestResetMirrorSequences() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTable := AttachSchema(s, "seq_src")
	dstTable := AttachSchema(s, "seq_dst")
	// mixed-case destination table and columns to exercise identifier quoting in the reset
	mixedSrcTable := AttachSchema(s, "seq_src_mixed")
	mixedDstTable := AttachSchema(s, "seq_Dst_MixedCase")
	quotedMixedDstTable := fmt.Sprintf(`"e2e_test_%s"."seq_Dst_MixedCase"`, s.suffix)

	// Create source tables with a serial column and insert rows
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id SERIAL PRIMARY KEY, val TEXT)", srcTable)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(val) VALUES ('a'),('b'),('c'),('d'),('e')", srcTable)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf(`CREATE TABLE %s("Id" SERIAL PRIMARY KEY, "Val" TEXT)`, mixedSrcTable)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf(`INSERT INTO %s("Val") VALUES ('x'),('y'),('z')`, mixedSrcTable)))

	// Create destination tables with same structure (serial column)
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id SERIAL PRIMARY KEY, val TEXT)", dstTable))
	require.NoError(s.t, err)
	_, err = s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf(`CREATE TABLE %s("Id" SERIAL PRIMARY KEY, "Val" TEXT)`, quotedMixedDstTable))
	require.NoError(s.t, err)

	// Create PG-to-PG mirror with initial snapshot only
	flowJobName := "reset_seq_" + s.suffix
	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     flowJobName,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcTable,
			DestinationTableIdentifier: dstTable,
		}, {
			SourceTableIdentifier:      mixedSrcTable,
			DestinationTableIdentifier: mixedDstTable,
		}},
		DoInitialSnapshot:   true,
		InitialSnapshotOnly: true,
		System:              protos.TypeSystem_PG,
		IdleTimeoutSeconds:  15,
		Version:             shared.InternalVersion_Latest,
	}

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)

	// Verify data arrived
	var rowCount int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		"SELECT COUNT(*) FROM "+dstTable).Scan(&rowCount)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(5), rowCount)

	var mixedRowCount int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		"SELECT COUNT(*) FROM "+quotedMixedDstTable).Scan(&mixedRowCount)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(3), mixedRowCount)

	// Before reset: destination sequence has not been advanced by the snapshot (ids were copied
	// explicitly), so it is not yet at the max id. pg_sequence_last_value is NULL until the
	// sequence is first used, so coalesce to 0.
	var seqValBefore int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("SELECT COALESCE(pg_sequence_last_value(pg_get_serial_sequence('%s', 'id')), 0)", dstTable)).Scan(&seqValBefore)
	require.NoError(s.t, err)
	require.NotEqual(s.t, int64(5), seqValBefore)

	// Call ResetMirrorSequences
	resetResp, err := s.ResetMirrorSequences(s.t.Context(), &protos.ResetMirrorSequencesRequest{
		FlowJobName: flowJobName,
	})
	require.NoError(s.t, err)
	require.True(s.t, resetResp.Ok)

	// After reset: sequence should be at 5 (max id)
	var seqValAfter int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("SELECT pg_sequence_last_value(pg_get_serial_sequence('%s', 'id'))", dstTable)).Scan(&seqValAfter)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(5), seqValAfter)

	// nextval should return 6
	var nextVal int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("SELECT nextval(pg_get_serial_sequence('%s', 'id'))", dstTable)).Scan(&nextVal)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(6), nextVal)

	// Mixed-case table: sequence should be at 3 (max id), nextval should return 4
	var mixedSeqValAfter int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("SELECT pg_sequence_last_value(pg_get_serial_sequence('%s', 'Id'))",
			quotedMixedDstTable)).Scan(&mixedSeqValAfter)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(3), mixedSeqValAfter)

	var mixedNextVal int64
	err = s.pg.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("SELECT nextval(pg_get_serial_sequence('%s', 'Id'))",
			quotedMixedDstTable)).Scan(&mixedNextVal)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(4), mixedNextVal)
}

func (s APITestSuite) TestResetMirrorSequences_EmptyTable() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	srcTable := AttachSchema(s, "seq_empty_src")
	dstTable := AttachSchema(s, "seq_empty_dst")

	// Create source table with a serial column but NO rows
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id SERIAL PRIMARY KEY, val TEXT)", srcTable)))

	// Create destination table with same structure
	_, err := s.pg.Conn().Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id SERIAL PRIMARY KEY, val TEXT)", dstTable))
	require.NoError(s.t, err)

	flowJobName := "reset_seq_empty_" + s.suffix
	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     flowJobName,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcTable,
			DestinationTableIdentifier: dstTable,
		}},
		DoInitialSnapshot:   true,
		InitialSnapshotOnly: true,
		System:              protos.TypeSystem_PG,
		IdleTimeoutSeconds:  15,
		Version:             shared.InternalVersion_Latest,
	}

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)

	// ResetMirrorSequences should succeed even with empty tables (no setval error)
	resetResp, err := s.ResetMirrorSequences(s.t.Context(), &protos.ResetMirrorSequencesRequest{
		FlowJobName: flowJobName,
	})
	require.NoError(s.t, err)
	require.True(s.t, resetResp.Ok)
}

func (s APITestSuite) TestResetMirrorSequences_NonPgDestination() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("only for PostgreSQL source")
	}

	tableName := "seq_ch"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id SERIAL PRIMARY KEY, val TEXT)", AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      "reset_seq_ch_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, tableName): tableName},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)

	// ResetMirrorSequences should fail for non-PG destination
	_, err = s.ResetMirrorSequences(s.t.Context(), &protos.ResetMirrorSequencesRequest{
		FlowJobName: flowConnConfig.FlowJobName,
	})
	require.Error(s.t, err)
	grpcStatus, ok := status.FromError(err)
	require.True(s.t, ok)
	require.Equal(s.t, codes.FailedPrecondition, grpcStatus.Code())
	require.Contains(s.t, grpcStatus.Message(), "only supported for PostgreSQL destinations")
}

func (s APITestSuite) TestSnapshotNullPartitionKey() {
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
	default:
		s.t.Skip("only testing with PostgreSQL and MySQL")
	}

	tableName := "null_partition"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text, updated_at timestamp)", AttachSchema(s, tableName))))
	// insert rows with both non-null and null partition key values
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val, updated_at) VALUES (1,'a','2024-01-01'), (2,'b',NULL), (3,'c','2024-01-02'), (4,'d',NULL)",
			AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "snapshot_null_pk_" + s.suffix,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      AttachSchema(s, tableName),
			DestinationTableIdentifier: tableName,
			PartitionKey:               "updated_at",
		}},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	EnvWaitForCount(env, s.ch, "all 4 rows including nulls should be snapshotted", tableName, "*", 4)
}

func (s APITestSuite) TestSnapshotNullExcludedPartitionKey() {
	switch s.source.(type) {
	case *PostgresSource, *MySqlSource:
	default:
		s.t.Skip("only testing with PostgreSQL and MySQL")
	}

	tableName := "null_excluded_partition"
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text, updated_at timestamp)", AttachSchema(s, tableName))))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val, updated_at) VALUES (1,'a','2024-01-01'), (2,'b',NULL), (3,'c','2024-01-02'), (4,'d',NULL)",
			AttachSchema(s, tableName))))

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName: "snapshot_null_excl_pk_" + s.suffix,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      AttachSchema(s, tableName),
			DestinationTableIdentifier: tableName,
			PartitionKey:               "updated_at",
			Exclude:                    []string{"updated_at"},
		}},
		Destination: s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitForFinished(s.t, env, 3*time.Minute)
	EnvWaitForCount(env, s.ch, "all 4 rows including nulls should be snapshotted", tableName, "id,val", 4)
}

func (s APITestSuite) TestGetMirrorRowCounts() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("row count validation is only supported for PostgreSQL source and destination")
	}

	srcTable1 := AttachSchema(s, "rowcount_src1")
	dstTable1 := AttachSchema(s, "rowcount_dst1")
	srcTable2 := AttachSchema(s, "rowcount_src2")
	dstTable2 := AttachSchema(s, "rowcount_dst2")
	srcTable3 := AttachSchema(s, "rowcount_src3")
	dstTable3 := AttachSchema(s, "rowcount_dst3")

	for _, tbl := range []string{srcTable1, srcTable2, srcTable3} {
		require.NoError(s.t, s.source.Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", tbl)))
	}
	for _, tbl := range []string{dstTable1, dstTable2, dstTable3} {
		_, err := s.pg.Conn().Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", tbl))
		require.NoError(s.t, err)
	}

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) SELECT g, 'v'||g FROM generate_series(1,3) g", srcTable1)))
	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) SELECT g, 'v'||g FROM generate_series(1,5) g", srcTable2)))

	flowJobName := "get_row_counts_" + s.suffix
	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     flowJobName,
		SourceName:      s.source.GeneratePeer(s.t).Name,
		DestinationName: s.pg.GeneratePeer(s.t).Name,
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: srcTable1, DestinationTableIdentifier: dstTable1},
			{SourceTableIdentifier: srcTable2, DestinationTableIdentifier: dstTable2},
			{SourceTableIdentifier: srcTable3, DestinationTableIdentifier: dstTable3},
		},
		DoInitialSnapshot:  true,
		System:             protos.TypeSystem_PG,
		IdleTimeoutSeconds: 15,
		Version:            shared.InternalVersion_Latest,
	}

	response, err := s.CreateCDCFlow(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	require.NotNil(s.t, response)

	tc := NewTemporalClient(s.t)
	env, err := GetPeerflow(s.t.Context(), s.catalog, tc, flowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	EnvWaitFor(s.t, env, 3*time.Minute, "wait for initial load to finish", func() bool {
		return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
	})
	s.waitForDestinationRowCount(env, dstTable1, 3)
	s.waitForDestinationRowCount(env, dstTable2, 5)
	s.waitForDestinationRowCount(env, dstTable3, 0)

	rowCounts, err := s.GetMirrorRowCounts(s.t.Context(), &protos.RowCountRequest{FlowJobName: flowJobName})
	require.NoError(s.t, err)
	require.NotNil(s.t, rowCounts)
	require.Len(s.t, rowCounts.TableCounts, 3)

	bySrc := make(map[string]*protos.TableRowCount, len(rowCounts.TableCounts))
	for _, tc := range rowCounts.TableCounts {
		bySrc[tc.SourceTable] = tc
	}
	require.Contains(s.t, bySrc, srcTable1)
	require.Contains(s.t, bySrc, srcTable2)
	require.Contains(s.t, bySrc, srcTable3)

	require.Equal(s.t, dstTable1, bySrc[srcTable1].DestinationTable)
	require.Equal(s.t, int64(3), bySrc[srcTable1].SourceCount)
	require.Equal(s.t, int64(3), bySrc[srcTable1].DestinationCount)
	require.False(s.t, bySrc[srcTable1].SourceIsApproximate)
	require.False(s.t, bySrc[srcTable1].DestinationIsApproximate)

	require.Equal(s.t, dstTable2, bySrc[srcTable2].DestinationTable)
	require.Equal(s.t, int64(5), bySrc[srcTable2].SourceCount)
	require.Equal(s.t, int64(5), bySrc[srcTable2].DestinationCount)

	require.Equal(s.t, dstTable3, bySrc[srcTable3].DestinationTable)
	require.Equal(s.t, int64(0), bySrc[srcTable3].SourceCount)
	require.Equal(s.t, int64(0), bySrc[srcTable3].DestinationCount)
	require.False(s.t, bySrc[srcTable3].SourceIsApproximate)
	require.False(s.t, bySrc[srcTable3].DestinationIsApproximate)

	filtered, err := s.GetMirrorRowCounts(s.t.Context(), &protos.RowCountRequest{
		FlowJobName:  flowJobName,
		SourceTables: []string{srcTable2},
	})
	require.NoError(s.t, err)
	require.Len(s.t, filtered.TableCounts, 1)
	require.Equal(s.t, srcTable2, filtered.TableCounts[0].SourceTable)
	require.Equal(s.t, int64(5), filtered.TableCounts[0].SourceCount)
	require.Equal(s.t, int64(5), filtered.TableCounts[0].DestinationCount)

	require.NoError(s.t, s.source.Exec(s.t.Context(),
		fmt.Sprintf("INSERT INTO %s(id, val) VALUES (4,'v4'),(5,'v5')", srcTable1)))
	s.waitForDestinationRowCount(env, dstTable1, 5)

	afterCdc, err := s.GetMirrorRowCounts(s.t.Context(), &protos.RowCountRequest{
		FlowJobName:  flowJobName,
		SourceTables: []string{srcTable1},
	})
	require.NoError(s.t, err)
	require.Len(s.t, afterCdc.TableCounts, 1)
	require.Equal(s.t, int64(5), afterCdc.TableCounts[0].SourceCount)
	require.Equal(s.t, int64(5), afterCdc.TableCounts[0].DestinationCount)

	env.Cancel(s.t.Context())
	RequireEnvCanceled(s.t, env)

	require.NoError(s.t, s.source.Exec(s.t.Context(), "DROP TABLE "+srcTable3))

	missingCounts, err := s.GetMirrorRowCounts(s.t.Context(), &protos.RowCountRequest{
		FlowJobName:  flowJobName,
		SourceTables: []string{srcTable3},
	})
	require.NoError(s.t, err)
	require.Len(s.t, missingCounts.TableCounts, 1)
	require.Equal(s.t, srcTable3, missingCounts.TableCounts[0].SourceTable)
	require.Equal(s.t, int64(-1), missingCounts.TableCounts[0].SourceCount)
	require.Equal(s.t, int64(0), missingCounts.TableCounts[0].DestinationCount)
}

func (s APITestSuite) TestGetMirrorRowCountsNonCDC() {
	_, ok := s.source.(*PostgresSource)
	if !ok {
		s.t.Skip("row count validation is only supported for PostgreSQL source and destination")
	}

	_, err := s.GetMirrorRowCounts(s.t.Context(), &protos.RowCountRequest{
		FlowJobName: "nonexistent_flow_" + s.suffix,
	})
	require.Error(s.t, err)
	grpcStatus, ok := status.FromError(err)
	require.True(s.t, ok)
	require.Equal(s.t, codes.InvalidArgument, grpcStatus.Code())
	require.Contains(s.t, grpcStatus.Message(), "not supported for query replication mirrors")
}
