package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	tp "github.com/Shopify/toxiproxy/v2/client"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// InstallDDLCapture runs the DDL capture script on conn's database as conn's user, with the psql
// command operators run, granting to role. PeerDB never installs capture itself.
func InstallDDLCapture(t *testing.T, conn *pgx.Conn, role string) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ddl.ScriptFile), []byte(ddl.Script), 0o600))
	args := ddl.InstallCommand(role)
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...) //nolint:gosec // the command InstallCommand gives operators
	cmd.Dir = dir
	cfg := conn.Config()
	cmd.Env = append(os.Environ(), "PGHOST="+cfg.Host, "PGPORT="+strconv.Itoa(int(cfg.Port)), "PGUSER="+cfg.User,
		"PGPASSWORD="+cfg.Password, "PGDATABASE="+cfg.Database)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
}

func cleanPostgres(ctx context.Context, conn *pgx.Conn, suffix string) error {
	// drop the e2e_test schema with the given suffix if it exists
	if _, err := conn.Exec(ctx, fmt.Sprintf("DROP SCHEMA IF EXISTS e2e_test_%s CASCADE", suffix)); err != nil {
		return fmt.Errorf("failed to drop e2e_test schema: %w", err)
	}

	// drop all open slots with the given suffix
	if _, err := conn.Exec(
		ctx,
		"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE $1",
		"%_"+suffix,
	); err != nil {
		return fmt.Errorf("failed to drop replication slots: %w", err)
	}

	// list all publications from pg_publication table
	rows, err := conn.Query(ctx,
		"SELECT pubname FROM pg_publication WHERE pubname LIKE $1",
		"%_"+suffix,
	)
	if err != nil {
		return fmt.Errorf("failed to list publications: %w", err)
	}
	publications, err := pgx.CollectRows[string](rows, pgx.RowTo)
	if err != nil {
		return fmt.Errorf("failed to read publications: %w", err)
	}

	for _, pubName := range publications {
		if _, err := conn.Exec(ctx, "DROP PUBLICATION "+pubName); err != nil {
			return fmt.Errorf("failed to drop publication %s: %w", pubName, err)
		}
	}

	return nil
}

func setupPostgresSchema(t *testing.T, conn *pgx.Conn, suffix string) error {
	t.Helper()

	setupTx, err := conn.Begin(t.Context())
	if err != nil {
		return fmt.Errorf("failed to start setup transaction")
	}

	// create an e2e_test schema
	if _, err := setupTx.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtext('Megaton Mile'))"); err != nil {
		return fmt.Errorf("failed to get lock: %w", err)
	}
	defer func() {
		deferErr := setupTx.Rollback(t.Context())
		if deferErr != pgx.ErrTxClosed && deferErr != nil {
			t.Errorf("error rolling back setup transaction: %v", err)
		}
	}()

	if _, err := setupTx.Exec(t.Context(), "CREATE SCHEMA e2e_test_"+suffix); err != nil {
		return fmt.Errorf("failed to create e2e_test schema: %w", err)
	}

	if _, err := setupTx.Exec(t.Context(), `
		CREATE OR REPLACE FUNCTION random_string(int) RETURNS TEXT as $$
			SELECT string_agg(substring('0123456789bcdefghijkmnpqrstvwxyz',
			round(random() * 32)::integer, 1), '') FROM generate_series(1, $1);
		$$ language sql;
		CREATE OR REPLACE FUNCTION random_bytes(bytea_length integer)
		RETURNS bytea AS $body$
			SELECT decode(string_agg(lpad(to_hex(width_bucket(random(), 0, 1, 256)-1),2,'0'), ''), 'hex')
			FROM generate_series(1, $1);
		$body$
		LANGUAGE 'sql'
		VOLATILE
		SET search_path = 'pg_catalog';
	`); err != nil {
		return fmt.Errorf("failed to create utility functions: %w", err)
	}

	return setupTx.Commit(t.Context())
}

type PostgresSource struct {
	*connpostgres.PostgresConnector
}

func SetupPostgres(t *testing.T, suffix string) (*PostgresSource, error) {
	t.Helper()

	connector, err := connpostgres.NewPostgresConnector(t.Context(),
		nil, internal.GetAncillaryPostgresConfigFromEnv())
	if err != nil {
		return nil, fmt.Errorf("failed to create postgres connection: %w", err)
	}
	conn := connector.Conn()

	if err := cleanPostgres(t.Context(), conn, suffix); err != nil {
		connector.Close()
		return nil, err
	}

	if err := setupPostgresSchema(t, conn, suffix); err != nil {
		connector.Close()
		return nil, err
	}

	return &PostgresSource{PostgresConnector: connector}, nil
}

// SetupPostgresTestContainerSource starts an isolated Postgres for tests that need server settings
// the shared source can't have, and registers a peer for it. CI and Tilt pass POSTGRES_IMAGE so it
// runs the same version as the shared source.
func SetupPostgresTestContainerSource(t *testing.T, suffix string, serverArgs ...string) (*PostgresSource, *protos.Peer) {
	t.Helper()
	image := os.Getenv("POSTGRES_IMAGE")
	require.NotEmpty(t, image, "POSTGRES_IMAGE must be set")

	// These throwaway servers run alongside every other container on the machine, so keep their
	// resource usage low. serverArgs come last, so a test can override any of these.
	cmd := append([]string{
		"postgres",
		"-c", "shared_buffers=16MB",
		"-c", "max_connections=30",
		"-c", "fsync=off",
		"-c", "autovacuum=off",
	}, serverArgs...)

	config := internal.GetAncillaryPostgresConfigFromEnv()
	ctr, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: image,
			Env: map[string]string{
				"POSTGRES_USER":     config.User,
				"POSTGRES_PASSWORD": config.Password,
				"POSTGRES_DB":       config.Database,
			},
			Cmd:          cmd,
			ExposedPorts: []string{"5432/tcp"},
			// the entrypoint starts a temporary server for initdb before the real one
			WaitingFor: wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(3 * time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, ctr, testcontainers.StopTimeout(30*time.Second))
	require.NoError(t, err)
	mappedPort, err := ctr.MappedPort(t.Context(), "5432/tcp")
	require.NoError(t, err)
	port, err := strconv.ParseUint(mappedPort.Port(), 10, 32)
	require.NoError(t, err)

	// keep the env host: host.docker.internal reaches the published port from both the test
	// process and the flow containers
	config.Port = uint32(port)
	config.RequireTls = false
	config.RootCa = nil

	connector, err := connpostgres.NewPostgresConnector(t.Context(), nil, config)
	require.NoError(t, err)
	require.NoError(t, setupPostgresSchema(t, connector.Conn(), suffix))

	peer := &protos.Peer{
		Name:   "pg_tc_" + suffix,
		Type:   protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{PostgresConfig: config},
	}
	CreatePeer(t, peer)
	return &PostgresSource{PostgresConnector: connector}, peer
}

func (s *PostgresSource) Connector() connectors.Connector {
	return s.PostgresConnector
}

func (s *PostgresSource) Teardown(t *testing.T, ctx context.Context, suffix string) {
	t.Helper()

	if s.PostgresConnector != nil {
		conn := s.PostgresConnector.Conn()
		t.Log("begin tearing down postgres schema", suffix)
		deadline := time.Now().Add(2 * time.Minute)
		for {
			if err := cleanPostgres(ctx, conn, suffix); err == nil {
				conn.Close(ctx)
				return
			} else if time.Now().After(deadline) {
				require.Fail(t, "failed to teardown postgres schema", "%s: %v", suffix, err)
			}
			time.Sleep(time.Second)
		}
	}
}

func TearDownPostgres(ctx context.Context, s PgSuite) {
	t := s.T()
	t.Helper()

	if conn := s.Connector(); conn != nil {
		conn := s.Connector().Conn()
		t.Log("begin tearing down postgres schema", s.Suffix())
		deadline := time.Now().Add(2 * time.Minute)
		for {
			err := cleanPostgres(ctx, conn, s.Suffix())
			if err == nil {
				conn.Close(ctx)
				return
			} else if time.Now().After(deadline) {
				require.Fail(t, "failed to teardown postgres schema", "%s: %v", s.Suffix(), err)
			}
			time.Sleep(time.Second)
		}
	}
}

func (s *PostgresSource) GeneratePeer(t *testing.T) *protos.Peer {
	t.Helper()
	return GeneratePostgresPeer(t)
}

func GeneratePostgresPeer(t *testing.T) *protos.Peer {
	t.Helper()

	config := internal.GetMutualTLSPostgresConfigFromEnv()
	if config == nil {
		config = internal.GetAncillaryPostgresConfigFromEnv()
	}

	peer := &protos.Peer{
		Name: "catalog",
		Type: protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{
			PostgresConfig: config,
		},
	}
	CreatePeer(t, peer)
	return peer
}

func (s *PostgresSource) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := s.PostgresConnector.Conn().Exec(ctx, sql, args...)
	return err
}

func (s *PostgresSource) GetRows(ctx context.Context, suffix string, table string, cols string) (*model.QRecordBatch, error) {
	pgQueryExecutor, err := s.PostgresConnector.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "testflow", "testpart")
	if err != nil {
		return nil, err
	}

	return pgQueryExecutor.ExecuteAndProcessQuery(
		ctx,
		fmt.Sprintf(`SELECT %s FROM e2e_test_%s.%s ORDER BY id`, cols, suffix, common.QuoteIdentifier(table)),
	)
}

// to avoid fetching rows from "child" tables ala Postgres table inheritance
func (s *PostgresSource) GetRowsOnly(ctx context.Context, suffix string, table string, cols string) (*model.QRecordBatch, error) {
	pgQueryExecutor, err := s.PostgresConnector.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "testflow", "testpart")
	if err != nil {
		return nil, err
	}

	return pgQueryExecutor.ExecuteAndProcessQuery(
		ctx,
		fmt.Sprintf(`SELECT %s FROM ONLY e2e_test_%s.%s ORDER BY id`, cols, suffix, common.QuoteIdentifier(table)),
	)
}

func RevokePermissionForTableColumns(ctx context.Context, conn *pgx.Conn, tableIdentifier string, selectedColumns []string) error {
	schemaTable, err := common.ParseTableIdentifier(tableIdentifier)
	if err != nil {
		return fmt.Errorf("failed to parse table identifier %s: %w", tableIdentifier, err)
	}

	// 1. Revoke all permissions on the table
	if _, err := conn.Exec(ctx, fmt.Sprintf("REVOKE ALL ON TABLE %s FROM postgres", schemaTable)); err != nil {
		return fmt.Errorf("failed to revoke permissions on table %s: %w", schemaTable, err)
	}

	columns := make([]string, len(selectedColumns))
	for i, col := range selectedColumns {
		columns[i] = common.QuoteIdentifier(col)
	}
	columnStr := strings.Join(columns, ", ")

	// 2. Grant SELECT permission on the columns
	if _, err := conn.Exec(ctx, fmt.Sprintf("GRANT SELECT (%s) ON %s TO postgres", columnStr, schemaTable)); err != nil {
		return fmt.Errorf("failed to grant SELECT permission on columns %s: %w", schemaTable, err)
	}

	return nil
}

func (s *PostgresSource) Query(ctx context.Context, query string) (*model.QRecordBatch, error) {
	pgQueryExecutor, err := s.PostgresConnector.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "testflow", "testpart")
	if err != nil {
		return nil, err
	}

	return pgQueryExecutor.ExecuteAndProcessQuery(ctx, query)
}

func GetLogCount(ctx context.Context, catalog shared.CatalogPool, flowJobName, errorType, pattern string) (int, error) {
	var count int
	err := catalog.QueryRow(ctx, fmt.Sprintf(`
		SELECT COUNT(*) FROM peerdb_stats.flow_errors
		WHERE error_type='%s' AND position('%s' in flow_name) > 0
		AND error_message ILIKE '%%%s%%'`, errorType, flowJobName, pattern)).Scan(&count)
	if err != nil {
		return 0, err
	}
	return count, nil
}

// Toxiproxy support for testing concurrent scenarios

var (
	toxiClient    *tp.Client
	toxiOnce      sync.Once
	toxiAdminPort = 18474
)

// InitToxiproxy initializes the Toxiproxy client (singleton pattern)
func InitToxiproxy() error {
	var err error
	toxiOnce.Do(func() {
		adminAddr := fmt.Sprintf("localhost:%d", toxiAdminPort)
		toxiClient = tp.NewClient(adminAddr)
		// Test connection
		_, err = toxiClient.Proxies()
	})
	return err
}

// SetupPostgresWithToxiproxy creates a PostgreSQL source that connects through Toxiproxy
func SetupPostgresWithToxiproxy(t *testing.T, suffix string, port uint32) (*PostgresSource, *tp.Proxy, error) {
	t.Helper()

	// Initialize Toxiproxy client
	if err := InitToxiproxy(); err != nil {
		return nil, nil, fmt.Errorf("failed to init toxiproxy: %w", err)
	}

	// Get or create proxy
	proxy, err := GetPostgresToxicProxy(t, suffix, port)
	if err != nil {
		return nil, nil, err
	}

	// Create config pointing to proxy
	config := internal.GetAncillaryPostgresConfigFromEnv()
	config.Host = "localhost"
	config.Port = port
	// Don't set RequireTls - let it use the default from env

	// Rest is same as SetupPostgres
	connector, err := connpostgres.NewPostgresConnector(t.Context(), nil, config)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create postgres connection: %w", err)
	}
	conn := connector.Conn()

	if err := cleanPostgres(t.Context(), conn, suffix); err != nil {
		connector.Close()
		return nil, nil, err
	}

	if err := setupPostgresSchema(t, conn, suffix); err != nil {
		connector.Close()
		return nil, nil, err
	}

	return &PostgresSource{PostgresConnector: connector}, proxy, nil
}

// GetPostgresToxicProxy gets or creates the PostgreSQL proxy
func GetPostgresToxicProxy(t *testing.T, suffix string, port uint32) (*tp.Proxy, error) {
	t.Helper()

	// Get upstream from environment configuration
	config := internal.GetAncillaryPostgresConfigFromEnv()
	upstreamHost := internal.PostgresSSHUpstreamHostWithFallback(config.Host)

	return toxiClient.CreateProxy("postgres_"+suffix,
		fmt.Sprintf("0.0.0.0:%d", port),
		fmt.Sprintf("%s:%d", upstreamHost, config.Port))
}
