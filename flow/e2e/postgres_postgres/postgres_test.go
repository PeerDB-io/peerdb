//go:build tilt

package postgres_postgres

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func (s PeerFlowE2ETestSuitePG) attachSchemaSuffix(tableName string) string {
	return fmt.Sprintf("e2e_test_%s.%s", s.suffix, tableName)
}

func (s PeerFlowE2ETestSuitePG) attachSuffix(input string) string {
	return fmt.Sprintf("%s_%s", input, s.suffix)
}

func (s PeerFlowE2ETestSuitePG) checkPeerdbColumns(dstSchemaQualified string, rowID int8) error {
	query := fmt.Sprintf(`SELECT "_PEERDB_IS_DELETED","_PEERDB_SYNCED_AT" FROM %s WHERE id = %d`,
		dstSchemaQualified, rowID)
	var isDeleted pgtype.Bool
	var syncedAt pgtype.Timestamp
	err := s.Conn().QueryRow(s.t.Context(), query).Scan(&isDeleted, &syncedAt)
	if err != nil {
		return fmt.Errorf("failed to query row: %w", err)
	}

	if !isDeleted.Bool {
		return fmt.Errorf("isDeleted is not true")
	}

	if !syncedAt.Valid {
		return fmt.Errorf("syncedAt is not valid")
	}

	return nil
}

func (s PeerFlowE2ETestSuitePG) Test_Geospatial_PG() {
	srcTableName := s.attachSchemaSuffix("test_geospatial_pg")
	dstTableName := s.attachSchemaSuffix("test_geospatial_pg_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			gg geography NOT NULL,
			gm geometry NOT NULL
		);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_geo_flow_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)

	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	// insert 1 row into the source table
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(gg, gm) VALUES ('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))','LINESTRING(0 0, 1 1, 2 2)')
		`, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	s.t.Log("Inserted 1 row into the source table")
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize shapes", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,gg,gm") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Types_QValue() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_types_q")
	dstTableName := s.attachSchemaSuffix("test_types_q_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS %s (id serial PRIMARY KEY,c1 BIGINT,c2 BYTEA,c4 BOOLEAN,
		c7 CHARACTER,c8 varchar,c9 CIDR,c11 DATE,c12 FLOAT,c13 DOUBLE PRECISION,
		c14 INET,c15 INTEGER,c21 MACADDR,
		c29 SMALLINT,c32 TEXT,
		c33 TIMESTAMP,c34 TIMESTAMPTZ,c35 TIME, c36 TIMETZ, c37 TIMETZ,
		c40 UUID, c42 INT[], c43 FLOAT[], c44 TEXT[], c45 UUID[],
		c46 DATE[], c47 TIMESTAMPTZ[], c48 TIMESTAMP[], c49 BOOLEAN[], c50 SMALLINT[]);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_types_q"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.SyncedAtColName = ""
	flowConnConfig.System = protos.TypeSystem_Q

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s SELECT 2,2,'\xdeadbeef',
			true,'s','test','1.1.10.2'::cidr,
			CURRENT_DATE,1.23,1.234,'192.168.1.5'::inet,1,
			'08:00:2b:01:02:03'::macaddr,
			1,'test',now(),now(),now()::time,'09:25:00+03'::timetz,'21:00:00 +00:00'::timetz,
			'66073c38-b8df-4bdb-bbca-1c97596b8940'::uuid,
			ARRAY[10299301,2579827],
			ARRAY[0.0003, 8902.0092],
			ARRAY['hello','bye'],
			ARRAY['66073c38-b8df-4bdb-bbca-1c97596b8940','cd76be3e-d20a-451b-8e60-015872d7f607']::uuid[],
			'{2020-01-01, 2020-01-02}'::date[],
			'{"2020-01-01 01:01:01+00", "2020-01-02 01:01:01+00"}'::timestamptz[],
			'{"2020-01-01 01:01:01", "2020-01-02 01:01:01"}'::timestamp[],
			'{true, false}'::boolean[],
			'{1,2}'::smallint[];
			`, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	s.t.Log("Inserted 1 row into the source table")
	allCols := strings.Join([]string{
		"c1", "c2", "c4",
		"c40", "id", "c9", "c11", "c12", "c13", "c14", "c15",
		"c21", "c29", "c33", "c34", "c35",
		"c7", "c8", "c32", "c42", "c43", "c44", "c45", "c46", "c47", "c48", "c49", "c50",
	}, ",")
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize types", func() bool {
		err := s.comparePGTables(srcTableName, dstTableName, allCols)
		if err != nil {
			s.t.Log("mismatch", err)
		}
		return err == nil
	})
	// Q type system converts timetz to UTC
	var c36 string
	require.NoError(s.t, s.Conn().QueryRow(s.t.Context(), "select c36 from "+dstTableName).Scan(&c36))
	require.Equal(s.t, "06:25:00+00", c36)

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Types_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_types_pg")
	dstTableName := s.attachSchemaSuffix("test_types_pg_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS %s (id serial PRIMARY KEY,c1 BIGINT,c2 BYTEA,c4 BOOLEAN,
		c7 CHARACTER,c8 varchar,c9 CIDR,c11 DATE,c12 FLOAT,c13 DOUBLE PRECISION,
		c14 INET,c15 INTEGER,c21 MACADDR,
		c29 SMALLINT,c32 TEXT,
		c33 TIMESTAMP,c34 TIMESTAMPTZ,c35 TIME, c36 TIMETZ, c37 TIMETZ,
		c40 UUID, c42 INT[], c43 FLOAT[], c44 TEXT[], c45 UUID[],
		c46 DATE[], c47 TIMESTAMPTZ[], c48 TIMESTAMP[], c49 BOOLEAN[], c50 SMALLINT[],
		c51 NUMERIC, c52 JSONB, c53 INTERVAL, c54 POINT,
		c55 HSTORE, c56 BIGINT[], c57 NUMERIC[], c58 JSONB[]);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_types_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.SyncedAtColName = ""
	flowConnConfig.System = protos.TypeSystem_PG

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s SELECT 2,2,'\xdeadbeef',
			true,'s','test','1.1.10.2'::cidr,
			CURRENT_DATE,1.23,1.234,'192.168.1.5'::inet,1,
			'08:00:2b:01:02:03'::macaddr,
			1,'test',now(),now(),now()::time,'09:25:00+03'::timetz,'21:00:00 +00:00'::timetz,
			'66073c38-b8df-4bdb-bbca-1c97596b8940'::uuid,
			ARRAY[10299301,2579827],
			ARRAY[0.0003, 8902.0092],
			ARRAY['hello','bye'],
			ARRAY['66073c38-b8df-4bdb-bbca-1c97596b8940','cd76be3e-d20a-451b-8e60-015872d7f607']::uuid[],
			'{2020-01-01, 2020-01-02}'::date[],
			'{"2020-01-01 01:01:01+00", "2020-01-02 01:01:01+00"}'::timestamptz[],
			'{"2020-01-01 01:01:01", "2020-01-02 01:01:01"}'::timestamp[],
			'{true, false}'::boolean[],
			'{1,2}'::smallint[],
			123456789.987654321::NUMERIC,
			'{"key": "value", "nested": {"inner": true}}'::JSONB,
			'1 year 2 months 3 days 4 hours 5 minutes 6 seconds'::INTERVAL,
			'(1.5, 2.5)'::POINT,
			'"key1"=>"val1","key2"=>"val2"'::HSTORE,
			ARRAY[1000000000000, 2000000000000]::BIGINT[],
			ARRAY[1.23, 4.56]::NUMERIC[],
			ARRAY['{"a":1}'::JSONB, '{"b":2}'::JSONB];
			`, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	s.t.Log("Inserted 1 row into the source table")
	allCols := strings.Join([]string{
		"c1", "c2", "c4",
		"c40", "id", "c9", "c11", "c12", "c13", "c14", "c15",
		"c21", "c29", "c33", "c34", "c35",
		"c7", "c8", "c32", "c42", "c43", "c44", "c45", "c46", "c47", "c48", "c49", "c50",
		"c51", "c52", "c53", "c54::text", "c55", "c56", "c57", "c58",
	}, ",")
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize types", func() bool {
		err := s.comparePGTables(srcTableName, dstTableName, allCols)
		if err != nil {
			s.t.Log("mismatch", err)
		}
		return err == nil
	})
	// PG type system preserves original offset
	var c36 string
	require.NoError(s.t, s.Conn().QueryRow(s.t.Context(), "select c36 from "+dstTableName).Scan(&c36))
	require.Equal(s.t, "09:25:00+03", c36)

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_PgVector() {
	srcTableName := "pg_pgvector"
	srcFullName := s.attachSchemaSuffix(srcTableName)
	dstTableName := "pg_pgvector_dst"

	require.NoError(s.t, s.Exec(s.t.Context(),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, v1 vector, hv halfvec, sv sparsevec)`, srcFullName)))
	require.NoError(s.t, s.Exec(s.t.Context(),
		fmt.Sprintf(`insert into %s (v1,hv,sv) values ('[1.5,2,3]','[1,2.5,3]','{1:1.5,3:3.5}/5')`, srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:   e2e.AddSuffix(s, srcTableName),
		TableMappings: e2e.TableMappings(s, srcTableName, dstTableName),
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	e2e.EnvWaitForEqualTablesWithNames(env, s, "check comparable types 1", srcTableName, dstTableName, "id,v1,hv,sv")

	require.NoError(s.t, s.Exec(s.t.Context(),
		fmt.Sprintf(`insert into %s (v1,hv,sv) values ('[1.5,2,3.5]','[1,2,3.5]','{2:2.5,3:3.5}/5')`, srcFullName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "check comparable types 2", srcTableName, dstTableName, "id,v1,hv,sv")

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_NaN_Infinity_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_nan_inf_pg")
	dstTableName := s.attachSchemaSuffix("test_nan_inf_pg_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			f4 REAL,
			f8 DOUBLE PRECISION,
			n NUMERIC
		);
	`, srcTableName))
	require.NoError(s.t, err)

	// insert before mirror starts to test initial load
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s (f4, f8, n) VALUES
			('NaN'::real, 'NaN'::double precision, 'NaN'::numeric),
			('Infinity'::real, 'Infinity'::double precision, NULL),
			('-Infinity'::real, '-Infinity'::double precision, NULL);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_nan_inf_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.SyncedAtColName = ""
	flowConnConfig.System = protos.TypeSystem_PG
	flowConnConfig.DoInitialSnapshot = true

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	// NaN != NaN in SQL so comparePGTables (EXCEPT-based) won't work;
	// compare via ::text cast instead.
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "initial load nan/inf", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,f4::text,f8::text,n::text") == nil
	})

	// insert more rows via CDC to test both paths
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s (f4, f8, n) VALUES
			('NaN'::real, 'Infinity'::double precision, 'NaN'::numeric),
			('-Infinity'::real, 'NaN'::double precision, NULL);
	`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted CDC NaN and Infinity rows into the source table")

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "cdc nan/inf", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,f4::text,f8::text,n::text") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Enums() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_enum_flow")
	dstTableName := s.attachSchemaSuffix("test_enum_flow_dst")
	createMoodEnum := "CREATE TYPE mood AS ENUM ('happy', 'sad', 'angry');"
	_, enumErr := s.Conn().Exec(s.t.Context(), createMoodEnum)
	if enumErr != nil &&
		!shared.IsSQLStateError(enumErr, pgerrcode.DuplicateObject, pgerrcode.UniqueViolation) {
		require.NoError(s.t, enumErr)
	}
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			my_mood mood,
			my_null_mood mood,
			moods mood[]
		);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_enum_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	_, err = s.Conn().Exec(s.t.Context(),
		fmt.Sprintf(`INSERT INTO %s(my_mood, my_null_mood, moods) VALUES ('happy',null,'{happy,angry}')`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted enums into the source table")
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize enum", func() bool {
		return s.checkEnums(srcTableName, dstTableName) == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Composite_PKey_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_simple_cpkey")
	dstTableName := s.attachSchemaSuffix("test_simple_cpkey_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT GENERATED ALWAYS AS IDENTITY,
			c1 INT GENERATED BY DEFAULT AS IDENTITY,
			c2 INT,
			t TEXT,
			PRIMARY KEY(id,t)
		);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_cpkey_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert, update and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	// insert 10 rows into the source table
	for i := range 10 {
		testValue := fmt.Sprintf("test_value_%d", i)
		_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c2,t) VALUES ($1,$2)
		`, srcTableName), i, testValue)
		e2e.EnvNoError(s.t, env, err)
	}
	s.t.Log("Inserted 10 rows into the source table")

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize 10 rows", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})

	_, err = s.Conn().Exec(s.t.Context(),
		fmt.Sprintf(`UPDATE %s SET c1=c1+1 WHERE MOD(c2,2)=$1`, srcTableName), 1)
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`DELETE FROM %s WHERE MOD(c2,2)=$1`, srcTableName), 0)
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize modifications", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})
	env.Cancel(s.t.Context())

	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Raw_Batch_Cleanup_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_raw_cleanup")
	dstTableName := s.attachSchemaSuffix("test_raw_cleanup_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			val TEXT
		);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_raw_cleanup_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 2
	flowConnConfig.System = protos.TypeSystem_PG
	flowConnConfig.Env = map[string]string{
		"PEERDB_POSTGRES_RAW_BATCH_CLEANUP_THRESHOLD": "2",
		"PEERDB_GROUP_NORMALIZE":                      "1",
	}

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	mirrorJobsTable := "_peerdb_internal.peerdb_mirror_jobs"
	rawTableName := `_peerdb_internal."_peerdb_raw_` +
		strings.ToLower(shared.ReplaceIllegalCharactersWithUnderscores(flowConnConfig.FlowJobName)) + `"`

	// Set REPLICA IDENTITY FULL so DELETE works when the table is published
	// (CI uses same PG for source/dest with FOR ALL TABLES publication)
	_, err = s.Conn().Exec(s.t.Context(), "ALTER TABLE "+rawTableName+" REPLICA IDENTITY FULL")
	require.NoError(s.t, err)

	// insert 5 rounds of 2 rows each to create 5 batches
	for round := range 5 {
		for j := range 2 {
			_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
				INSERT INTO %s(val) VALUES ($1)
			`, srcTableName), fmt.Sprintf("val_%d_%d", round, j))
			e2e.EnvNoError(s.t, env, err)
		}
		expectedBatchID := int64(round + 1)
		e2e.EnvWaitFor(s.t, env, 3*time.Minute, fmt.Sprintf("normalize batch %d", expectedBatchID), func() bool {
			var normBatchID int64
			err := s.Conn().QueryRow(s.t.Context(),
				fmt.Sprintf("SELECT normalize_batch_id FROM %s WHERE mirror_job_name=$1", mirrorJobsTable),
				flowConnConfig.FlowJobName,
			).Scan(&normBatchID)
			return err == nil && normBatchID >= expectedBatchID
		})
	}

	// wait for cleanup to take effect - with threshold=2 and 5 batches,
	// cutoff = 5 - 2 = 3, so batches 1,2 are deleted, batches 3,4,5 remain (6 rows)
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "raw table cleanup", func() bool {
		var rawCount int64
		err := s.Conn().QueryRow(s.t.Context(),
			"SELECT count(*) FROM "+rawTableName,
		).Scan(&rawCount)
		s.t.Logf("raw table row count: %d", rawCount)
		return err == nil && rawCount == 6
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Composite_PKey_Toast_1_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_cpkey_toast1")
	dstTableName := s.attachSchemaSuffix("test_cpkey_toast1_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT GENERATED ALWAYS AS IDENTITY,
			c1 INT GENERATED BY DEFAULT AS IDENTITY,
			c2 INT,
			t TEXT,
			t2 TEXT,
			PRIMARY KEY(id,t)
		);`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_cpkey_toast1_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert, update and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	rowsTx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)

	// insert 10 rows into the source table
	for i := range 10 {
		testValue := fmt.Sprintf("test_value_%d", i)
		_, err = rowsTx.Exec(s.t.Context(), fmt.Sprintf(
			`INSERT INTO %s(c2,t,t2) VALUES ($1,$2,random_string(9000))`, srcTableName), i, testValue)
		e2e.EnvNoError(s.t, env, err)
	}
	s.t.Log("Inserted 10 rows into the source table")

	_, err = rowsTx.Exec(s.t.Context(),
		fmt.Sprintf(`UPDATE %s SET c1=c1+1 WHERE MOD(c2,2)=$1`, srcTableName), 1)
	e2e.EnvNoError(s.t, env, err)
	_, err = rowsTx.Exec(s.t.Context(), fmt.Sprintf(`DELETE FROM %s WHERE MOD(c2,2)=$1`, srcTableName), 0)
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvNoError(s.t, env, rowsTx.Commit(s.t.Context()))

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize tx", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t,t2") == nil
	})
	env.Cancel(s.t.Context())

	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Composite_PKey_Toast_2_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_cpkey_toast2")
	dstTableName := s.attachSchemaSuffix("test_cpkey_toast2_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT GENERATED ALWAYS AS IDENTITY,
			c1 INT GENERATED BY DEFAULT AS IDENTITY,
			c2 INT,
			t TEXT,
			t2 TEXT,
			PRIMARY KEY(id,t)
		);`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_cpkey_toast2_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert, update and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	// insert 10 rows into the source table
	for i := range 10 {
		testValue := fmt.Sprintf("test_value_%d", i)
		_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
			`INSERT INTO %s(c2,t,t2) VALUES ($1,$2,random_string(9000))`, srcTableName), i, testValue)
		e2e.EnvNoError(s.t, env, err)
	}
	s.t.Log("Inserted 10 rows into the source table")

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize 10 rows", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t,t2") == nil
	})
	_, err = s.Conn().Exec(s.t.Context(),
		fmt.Sprintf(`UPDATE %s SET c1=c1+1 WHERE MOD(c2,2)=$1`, srcTableName), 1)
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`DELETE FROM %s WHERE MOD(c2,2)=$1`, srcTableName), 0)
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize update", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t,t2") == nil
	})

	env.Cancel(s.t.Context())

	e2e.RequireEnvCanceled(s.t, env)
}

// A primary key update sends a key-only old tuple, so an unchanged TOAST value
// must come from the destination row at the old key, not from that old tuple.
func (s PeerFlowE2ETestSuitePG) Test_PKey_Update_Unchanged_Toast_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_pkey_upd_toast")
	dstTableName := s.attachSchemaSuffix("test_pkey_upd_toast_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY,
			c INT,
			big TEXT NOT NULL
		);`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_pkey_upd_toast_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100
	// key-moving updates are replayed in source order only for the PG type system
	flowConnConfig.System = protos.TypeSystem_PG

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		`INSERT INTO %s(id,c,big) SELECT i,i,random_string(9000) FROM generate_series(1,4) i`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize inserts", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c,big") == nil
	})

	tx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)
	_, err = tx.Exec(s.t.Context(), fmt.Sprintf(`UPDATE %s SET id=id+100 WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = tx.Exec(s.t.Context(), fmt.Sprintf(`UPDATE %s SET id=id+100,c=c+1 WHERE id=2`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = tx.Exec(s.t.Context(), fmt.Sprintf(`UPDATE %s SET c=c+1 WHERE id=3`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvNoError(s.t, env, tx.Commit(s.t.Context()))

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize key updates", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c,big") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_PeerDB_Columns() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_peerdb_cols")
	dstTableName := s.attachSchemaSuffix("test_peerdb_cols_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			key TEXT NOT NULL,
			value TEXT NOT NULL
		);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_peerdb_cols_mirror"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
		SoftDelete:       true,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	// insert 1 row into the source table
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"INSERT INTO %s(key, value) VALUES ('test_key', 'test_value')", srcTableName))
	e2e.EnvNoError(s.t, env, err)

	// delete that row
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"DELETE FROM %s WHERE id=1", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted and deleted a row for peerdb column check")

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize insert/delete", func() bool {
		return s.checkPeerdbColumns(dstTableName, 1) == nil
	})
	env.Cancel(s.t.Context())

	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Soft_Delete_Basic() {
	tc := e2e.NewTemporalClient(s.t)

	cmpTableName := s.attachSchemaSuffix("test_softdel")
	srcTableName := cmpTableName + "_src"
	dstTableName := s.attachSchemaSuffix("test_softdel_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 INT,
			c2 INT,
			t TEXT
		);
	`, srcTableName))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_softdel"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		SourceName:        e2e.GeneratePostgresPeer(s.t).Name,
		SoftDeleteColName: "_PEERDB_IS_DELETED",
		SyncedAtColName:   "_PEERDB_SYNCED_AT",
		MaxBatchSize:      100,
	}

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert, update and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c1,c2,t) VALUES (1,2,random_string(9000))`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize row", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			UPDATE %s SET c1=c1+4 WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize update", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})
	// since we delete stuff, create another table to compare with
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			CREATE TABLE %s AS SELECT * FROM %s`, cmpTableName, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			DELETE FROM %s WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize delete", func() bool {
		return s.comparePGTables(srcTableName, dstTableName+` WHERE NOT "_PEERDB_IS_DELETED"`, "id,c1,c2,t") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	// verify our updates and delete happened
	err = s.comparePGTables(cmpTableName, dstTableName, "id,c1,c2,t")
	require.NoError(s.t, err)

	softDeleteQuery := fmt.Sprintf(
		`SELECT COUNT(*) FROM %s WHERE "_PEERDB_IS_DELETED"`,
		dstTableName,
	)
	numRows, err := s.RunInt64Query(softDeleteQuery)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(1), numRows)
}

func (s PeerFlowE2ETestSuitePG) Test_Soft_Delete_IUD_Same_Batch() {
	tc := e2e.NewTemporalClient(s.t)

	cmpTableName := s.attachSchemaSuffix("test_softdel_iud")
	srcTableName := cmpTableName + "_src"
	dstTableName := s.attachSchemaSuffix("test_softdel_iud_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 INT,
			c2 INT,
			t TEXT
		);
	`, srcTableName))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_softdel_iud"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		SourceName:        e2e.GeneratePostgresPeer(s.t).Name,
		SoftDeleteColName: "_PEERDB_IS_DELETED",
		SyncedAtColName:   "_PEERDB_SYNCED_AT",
		MaxBatchSize:      100,
	}

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert, update and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)

	insertTx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)

	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c1,c2,t) VALUES (1,2,random_string(9000))`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			UPDATE %s SET c1=c1+4 WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	// since we delete stuff, create another table to compare with
	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			CREATE TABLE %s AS SELECT * FROM %s`, cmpTableName, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			DELETE FROM %s WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvNoError(s.t, env, insertTx.Commit(s.t.Context()))

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize tx", func() bool {
		return s.comparePGTables(cmpTableName, dstTableName, "id,c1,c2,t") == nil
	})

	softDeleteQuery := fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE "_PEERDB_IS_DELETED"`, dstTableName)
	e2e.EnvWaitFor(s.t, env, time.Minute, "normalize soft delete", func() bool {
		numRows, err := s.RunInt64Query(softDeleteQuery)
		return err == nil && numRows == 1
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Soft_Delete_UD_Same_Batch() {
	cmpTableName := s.attachSchemaSuffix("test_softdel_ud")
	srcTableName := cmpTableName + "_src"
	dstTableName := s.attachSchemaSuffix("test_softdel_ud_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 INT,
			c2 INT,
			t TEXT
		);
	`, srcTableName))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_softdel_ud"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		SourceName:        e2e.GeneratePostgresPeer(s.t).Name,
		SoftDeleteColName: "_PEERDB_IS_DELETED",
		SyncedAtColName:   "_PEERDB_SYNCED_AT",
		MaxBatchSize:      100,
	}

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert, update and delete rows in the table.
	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c1,c2,t) VALUES (1,2,random_string(9000))`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize row", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})

	insertTx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)
	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			UPDATE %s SET t=random_string(10000) WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			UPDATE %s SET c1=c1+4 WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = insertTx.Exec(s.t.Context(), fmt.Sprintf(`
			DELETE FROM %s WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvNoError(s.t, env, insertTx.Commit(s.t.Context()))

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize transaction", func() bool {
		return s.comparePGTables(srcTableName,
			dstTableName+` WHERE NOT "_PEERDB_IS_DELETED"`, "id,c1,c2,t") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	// verify our updates and delete happened
	require.NoError(s.t, err)

	softDeleteQuery := fmt.Sprintf(`
		SELECT COUNT(*) FROM %s WHERE "_PEERDB_IS_DELETED"`,
		dstTableName)
	numRows, err := s.RunInt64Query(softDeleteQuery)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(1), numRows)
}

func (s PeerFlowE2ETestSuitePG) Test_Soft_Delete_Insert_After_Delete() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_softdel_iad")
	dstTableName := s.attachSchemaSuffix("test_softdel_iad_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
			c1 INT,
			c2 INT,
			t TEXT
		);
	`, srcTableName))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_softdel_iad"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		SourceName:        e2e.GeneratePostgresPeer(s.t).Name,
		SoftDeleteColName: "_PEERDB_IS_DELETED",
		SyncedAtColName:   "_PEERDB_SYNCED_AT",
		MaxBatchSize:      100,
	}

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c1,c2,t) VALUES (1,2,random_string(9000))`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize row", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			DELETE FROM %s WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize delete", func() bool {
		return s.comparePGTables(srcTableName, dstTableName+` WHERE NOT "_PEERDB_IS_DELETED"`, "id,c1,c2,t") == nil
	})
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(id,c1,c2,t) VALUES (1,3,4,random_string(10000))`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize reinsert", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2,t") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	softDeleteQuery := fmt.Sprintf(`
		SELECT COUNT(*) FROM %s WHERE "_PEERDB_IS_DELETED"`,
		dstTableName)
	numRows, err := s.RunInt64Query(softDeleteQuery)
	require.NoError(s.t, err)
	require.Equal(s.t, int64(0), numRows)
}

func (s PeerFlowE2ETestSuitePG) Test_Soft_Delete_Key_Only_Delete_With_Insert() {
	tc := e2e.NewTemporalClient(s.t)

	cmpTableName := s.attachSchemaSuffix("test_softdel_kod")
	srcTableName := cmpTableName + "_src"
	dstTableName := s.attachSchemaSuffix("test_softdel_kod_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 INT,
			c2 INT
		);
	`, srcTableName))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_softdel_kod"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		SourceName:        e2e.GeneratePostgresPeer(s.t).Name,
		SoftDeleteColName: "_PEERDB_IS_DELETED",
		SyncedAtColName:   "_PEERDB_SYNCED_AT",
		MaxBatchSize:      100,
	}

	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c1,c2) VALUES (1,2)`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize row", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,c1,c2") == nil
	})
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			CREATE TABLE %s AS SELECT * FROM %s`, cmpTableName, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	// The insert gives the batch an update arm for empty unchanged toast columns,
	// which the key-only delete of id=1 must not take.
	tx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)
	_, err = tx.Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s(c1,c2) VALUES (3,4)`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = tx.Exec(s.t.Context(), fmt.Sprintf(`
			DELETE FROM %s WHERE id=1`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvNoError(s.t, env, tx.Commit(s.t.Context()))

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize transaction", func() bool {
		return s.comparePGTables(srcTableName, dstTableName+` WHERE NOT "_PEERDB_IS_DELETED"`, "id,c1,c2") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	require.NoError(s.t, s.comparePGTables(cmpTableName, dstTableName+` WHERE "_PEERDB_IS_DELETED"`, "id,c1,c2"))
}

func (s PeerFlowE2ETestSuitePG) Test_Supported_Mixed_Case_Table() {
	tc := e2e.NewTemporalClient(s.t)

	stmtSrcTableName := fmt.Sprintf(`e2e_test_%s."%s"`, s.suffix, "testMixedCase")
	srcTableName := s.attachSchemaSuffix("testMixedCase")
	stmtDstTableName := fmt.Sprintf(`e2e_test_%s."%s"`, s.suffix, "testMixedCaseDst")
	dstTableName := s.attachSchemaSuffix("testMixedCaseDst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			"pulseArmor" SERIAL PRIMARY KEY,
			"highGold" TEXT NOT NULL,
			"eVe" TEXT NOT NULL,
			id SERIAL
		);
	`, stmtSrcTableName))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_mixed_case"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
			},
		},
		SourceName:   e2e.GeneratePostgresPeer(s.t).Name,
		MaxBatchSize: 100,
	}

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert and delete rows in the table.
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)
	// insert 20 rows into the source table
	for i := range 10 {
		testKey := fmt.Sprintf("test_key_%d", i)
		testValue := fmt.Sprintf("test_value_%d", i)
		_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			INSERT INTO %s ("highGold","eVe") VALUES ($1, $2)
		`, stmtSrcTableName), testKey, testValue)
		e2e.EnvNoError(s.t, env, err)
	}
	s.t.Log("Inserted 20 rows into the source table")

	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize mixed case", func() bool {
		return s.comparePGTables(stmtSrcTableName, stmtDstTableName,
			"id,\"pulseArmor\",\"highGold\",\"eVe\"") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Multiple_Parallel_Initial() {
	tableMapping := make([]*protos.TableMapping, 5)
	for i := range tableMapping {
		srcTable := fmt.Sprintf("test_multi_init_%d", i)
		dstTable := srcTable + "_dst"
		s.setupSourceTable(srcTable, (i+1)*101)
		tableMapping[i] = &protos.TableMapping{
			SourceTableIdentifier:      s.attachSchemaSuffix(srcTable),
			DestinationTableIdentifier: s.attachSchemaSuffix(dstTable),
		}
	}

	config := &protos.FlowConnectionConfigs{
		DoInitialSnapshot:           true,
		InitialSnapshotOnly:         true,
		FlowJobName:                 s.attachSuffix("test_multi_init"),
		DestinationName:             s.Peer().Name,
		TableMappings:               tableMapping,
		SourceName:                  e2e.GeneratePostgresPeer(s.t).Name,
		CdcStagingPath:              "",
		SnapshotMaxParallelWorkers:  4,
		SnapshotNumTablesInParallel: 3,
	}

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)
	e2e.EnvWaitForFinished(s.t, env, 3*time.Minute)
	for _, tm := range config.TableMappings {
		require.NoError(s.t, s.comparePGTables(tm.SourceTableIdentifier, tm.DestinationTableIdentifier, "id,address,asset_id"))
	}
}

func (s PeerFlowE2ETestSuitePG) Test_ContinueAsNew() {
	srcTableName := s.attachSchemaSuffix("test_continueasnew")
	dstTableName := s.attachSchemaSuffix("test_continueasnew_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			key TEXT NOT NULL,
			value TEXT NOT NULL
		);
	`, srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_continueasnew_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 2
	flowConnConfig.IdleTimeoutSeconds = 10

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)

	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	for i := range 144 {
		testKey := fmt.Sprintf("test_key_%d", i)
		testValue := fmt.Sprintf("test_value_%d", i)
		_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(key, value) VALUES ($1, $2)
		`, srcTableName), testKey, testValue)
		e2e.EnvNoError(s.t, env, err)
	}
	s.t.Log("Inserted 144 rows into the source table")

	e2e.EnvWaitFor(s.t, env, 4*time.Minute, "normalize 72 syncs", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,key,value") == nil
	})
	env.Cancel(s.t.Context())

	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Dynamic_Mirror_Config_Via_Signals() {
	srcTable1Name := s.attachSchemaSuffix("test_dynconfig_1")
	srcTable2Name := s.attachSchemaSuffix("test_dynconfig_2")
	dstTable1Name := s.attachSchemaSuffix("test_dynconfig_1_dst")
	dstTable2Name := s.attachSchemaSuffix("test_dynconfig_2_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
			t TEXT DEFAULT md5(random()::text));
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
			t TEXT DEFAULT md5(random()::text));
	`, srcTable1Name, srcTable2Name))
	require.NoError(s.t, err)

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_dynconfig"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTable1Name,
				DestinationTableIdentifier: dstTable1Name,
			},
		},
		SourceName:                  s.Peer().Name,
		MaxBatchSize:                6,
		IdleTimeoutSeconds:          7,
		DoInitialSnapshot:           true,
		SnapshotNumRowsPerPartition: 1000,
		SnapshotMaxParallelWorkers:  1,
		SnapshotNumTablesInParallel: 1,
	}

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, config)

	addRows := func(numRows int) {
		for range numRows {
			_, err = s.Conn().Exec(s.t.Context(),
				fmt.Sprintf(`INSERT INTO %s DEFAULT VALUES`, srcTable1Name))
			e2e.EnvNoError(s.t, env, err)
			_, err = s.Conn().Exec(s.t.Context(),
				fmt.Sprintf(`INSERT INTO %s DEFAULT VALUES`, srcTable2Name))
			e2e.EnvNoError(s.t, env, err)
		}
		s.t.Logf("Inserted %d rows into the source table", numRows)
	}

	// add before to test initial load too.
	addRows(18)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)
	// insert 18 rows into the source tables, exactly 3 batches
	addRows(18)

	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize 18 records - first table", func() bool {
		return s.comparePGTables(srcTable1Name, dstTable1Name, "id,t") == nil
	})

	workflowState := e2e.EnvGetWorkflowState(s.t, env)
	assert.EqualValues(s.t, 7, workflowState.SyncFlowOptions.IdleTimeoutSeconds)
	assert.EqualValues(s.t, 6, workflowState.SyncFlowOptions.BatchSize)
	assert.Len(s.t, workflowState.SyncFlowOptions.TableMappings, 1)
	assert.Len(s.t, workflowState.SyncFlowOptions.SrcTableIdNameMapping, 1)

	if !s.t.Failed() {
		e2e.SignalWorkflow(s.t.Context(), env, model.FlowSignal, model.PauseSignal)
		e2e.EnvWaitFor(s.t, env, 1*time.Minute, "paused workflow", func() bool {
			return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_PAUSED
		})

		_, err = s.Conn().Exec(s.t.Context(),
			`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			 WHERE query LIKE '%START_REPLICATION%' AND query LIKE '%dynconfig%' AND backend_type='walsender'`)
		require.NoError(s.t, err)
		time.Sleep(5 * time.Second)

		// add rows to both tables before resuming - should handle
		addRows(18)

		e2e.SignalWorkflow(s.t.Context(), env, model.CDCDynamicPropertiesSignal, &protos.CDCFlowConfigUpdate{
			IdleTimeout: 14,
			BatchSize:   12,
			AdditionalTables: []*protos.TableMapping{
				{
					SourceTableIdentifier:      srcTable2Name,
					DestinationTableIdentifier: dstTable2Name,
				},
			},
		})

		e2e.EnvWaitFor(s.t, env, 1*time.Minute, "resumed workflow", func() bool {
			return env.GetFlowStatus(s.t) == protos.FlowStatus_STATUS_RUNNING
		})
		e2e.EnvWaitFor(s.t, env, 2*time.Minute, "normalize 18 records - first table", func() bool {
			return s.comparePGTables(srcTable1Name, dstTable1Name, "id,t") == nil
		})
		e2e.EnvWaitFor(s.t, env, 2*time.Minute, "initial load + normalize 18 records - second table", func() bool {
			return s.comparePGTables(srcTable2Name, dstTable2Name, "id,t") == nil
		})

		workflowState = e2e.EnvGetWorkflowState(s.t, env)
		assert.EqualValues(s.t, 14, workflowState.SyncFlowOptions.IdleTimeoutSeconds)
		assert.EqualValues(s.t, 12, workflowState.SyncFlowOptions.BatchSize)
		assert.Len(s.t, workflowState.SyncFlowOptions.TableMappings, 2)
		assert.Len(s.t, workflowState.SyncFlowOptions.SrcTableIdNameMapping, 2)
	}

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_TypeSystem_PG() {
	srcTableName := s.attachSchemaSuffix("test_typesystem_pg")
	dstTableName := s.attachSchemaSuffix("test_typesystem_pg_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		create table %[1]s (
			id uuid not null primary key default gen_random_uuid(),
			created_at timestamptz not null default now(),
			updated_at timestamp,
			j json,
			jb jsonb,
			aa32 integer[][],
			currency char(3)
		)`, srcTableName))
	require.NoError(s.t, err)

	for range 3 {
		_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		insert into %s (updated_at, j, jb, aa32, currency) values (
			NOW(),'{"b" : 123}','{"b" : 123}','{{3,2,1},{6,5,4},{9,8,7}}','ISK'
		)`, srcTableName))
		require.NoError(s.t, err)
	}

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_typesystem_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.System = protos.TypeSystem_PG
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.SyncedAtColName = ""

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)

	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		insert into %s (updated_at, j, jb, aa32, currency) values (
			NOW(),'{"b" : 123}','{"b" : 123}','{{3,2,1},{6,5,4},{9,8,7}}','ISK'
		)`, srcTableName))
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize rows", func() bool {
		err := s.comparePGTables(srcTableName, dstTableName, "id,created_at,updated_at,j::text,jb,aa32,currency")
		if err != nil {
			s.t.Log(err.Error())
		}
		return err == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Test_Identity_PKey_PG replicates a table whose primary key is GENERATED ALWAYS AS IDENTITY, with another
// ALWAYS identity column, into a destination table with the same schema. Normalize must insert identity
// columns with OVERRIDING SYSTEM VALUE without ever updating them.
func (s PeerFlowE2ETestSuitePG) Test_Identity_PKey_PG() {
	srcTableName := s.attachSchemaSuffix("test_identity_pkey_pg")
	dstTableName := s.attachSchemaSuffix("test_identity_pkey_pg_dst")

	for _, table := range []string{srcTableName, dstTableName} {
		_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`CREATE TABLE %s (
			id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			seq INT GENERATED ALWAYS AS IDENTITY (START WITH 100) UNIQUE,
			a INT NOT NULL,
			v TEXT)`, table))
		require.NoError(s.t, err)
	}
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"INSERT INTO %s (a, v) SELECT g, 'snap_' || g FROM generate_series(1, 5) g", srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_identity_pkey_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.System = protos.TypeSystem_PG
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.SyncedAtColName = ""

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	waitForMatch := func(reason string, count int) {
		e2e.EnvWaitFor(s.t, env, 3*time.Minute, reason, func() bool {
			err := errors.Join(
				s.compareCounts(dstTableName, int64(count)),
				s.comparePGTables(srcTableName, dstTableName, "id,seq,a,v"),
			)
			if err != nil {
				s.t.Log(err.Error())
			}
			return err == nil
		})
	}
	waitForMatch("initial load", 5)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"INSERT INTO %s (a, v) SELECT g, 'cdc_' || g FROM generate_series(6, 8) g", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"UPDATE %s SET a = a + 100, v = 'updated' WHERE id IN (2, 7)", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf("DELETE FROM %s WHERE id IN (3, 8)", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	waitForMatch("cdc insert/update/delete", 6)

	// update-only batch, for a snapshotted row and a CDC-inserted row
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"UPDATE %s SET a = a + 1000, v = 'update_only' WHERE id IN (5, 6)", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	waitForMatch("cdc update only", 6)

	// insert, update and delete within one transaction so they land in the same batch
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`BEGIN;
		INSERT INTO %[1]s (a, v) VALUES (9, 'tx');
		UPDATE %[1]s SET v = 'tx_updated' WHERE a = 9;
		UPDATE %[1]s SET v = NULL WHERE id = 1;
		DELETE FROM %[1]s WHERE id = 4;
		COMMIT`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	waitForMatch("cdc mixed batch", 6)

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Test_Identity_Only_PKey_PG covers a table whose only column is a GENERATED ALWAYS AS IDENTITY primary key,
// which leaves normalize with no columns to update, so the matched branch must become DO NOTHING.
func (s PeerFlowE2ETestSuitePG) Test_Identity_Only_PKey_PG() {
	srcTableName := s.attachSchemaSuffix("test_identity_only_pkey_pg")
	dstTableName := s.attachSchemaSuffix("test_identity_only_pkey_pg_dst")

	for _, table := range []string{srcTableName, dstTableName} {
		_, err := s.Conn().Exec(s.t.Context(),
			fmt.Sprintf("CREATE TABLE %s (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY)", table))
		require.NoError(s.t, err)
	}
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"INSERT INTO %s SELECT FROM generate_series(1, 3)", srcTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_identity_only_pkey_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.System = protos.TypeSystem_PG
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.SyncedAtColName = ""

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	waitForMatch := func(reason string, count int) {
		e2e.EnvWaitFor(s.t, env, 3*time.Minute, reason, func() bool {
			err := errors.Join(
				s.compareCounts(dstTableName, int64(count)),
				s.comparePGTables(srcTableName, dstTableName, "id"),
			)
			if err != nil {
				s.t.Log(err.Error())
			}
			return err == nil
		})
	}
	waitForMatch("initial load", 3)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		"INSERT INTO %s SELECT FROM generate_series(1, 2)", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	waitForMatch("cdc insert", 5)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf("DELETE FROM %s WHERE id IN (2, 4)", srcTableName))
	e2e.EnvNoError(s.t, env, err)
	waitForMatch("cdc delete", 3)

	// insert and delete within one transaction so they land in the same batch
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`BEGIN;
		INSERT INTO %[1]s SELECT FROM generate_series(1, 2);
		DELETE FROM %[1]s WHERE id IN (1, 6);
		COMMIT`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	waitForMatch("cdc mixed batch", 3)

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_TransformRecordScript() {
	srcTableName := s.attachSchemaSuffix("test_transrecord_pg")
	dstTableName := s.attachSchemaSuffix("test_transrecord_pg_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		create table %[1]s (
			id uuid not null primary key default gen_random_uuid(),
			val int
		)`, srcTableName))
	require.NoError(s.t, err)

	e2e.InsertScript(s.t, "cdc_transform_record", "lua", "function transformRecord(r) if r.row then r.row.val = 1729 end end")

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_transrecord_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.Script = "cdc_transform_record"

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)

	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf("insert into %s (val) values (1)", srcTableName))
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize rows", func() bool {
		err := s.compareCounts(dstTableName, 1)
		if err != nil {
			s.t.Log(err.Error())
		}
		return err == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	var exists bool
	err = s.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("select exists(select * from %s where val <> 1729)", dstTableName)).Scan(&exists)
	require.NoError(s.t, err)
	require.False(s.t, exists)
}

func (s PeerFlowE2ETestSuitePG) Test_TransformRowScript() {
	srcTableName := s.attachSchemaSuffix("test_transrow_pg")
	dstTableName := s.attachSchemaSuffix("test_transrow_pg_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		create table %[1]s (
			id uuid not null primary key default gen_random_uuid(),
			val int
		)`, srcTableName))
	require.NoError(s.t, err)

	e2e.InsertScript(s.t, "cdc_transform_row", "lua", "function transformRow(r) r.val = 1729 end")

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_transrow_pg"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.Script = "cdc_transform_row"

	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)

	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf("insert into %s (val) values (1)", srcTableName))
	e2e.EnvNoError(s.t, env, err)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize rows", func() bool {
		err := s.compareCounts(dstTableName, 1)
		if err != nil {
			s.t.Log(err.Error())
		}
		return err == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	var exists bool
	err = s.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf("select exists(select * from %s where val <> 1729)", dstTableName)).Scan(&exists)
	require.NoError(s.t, err)
	require.False(s.t, exists)
}

func (s PeerFlowE2ETestSuitePG) Test_Mixed_Case_Schema_Changes_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := "test_mixed_case_schema_changes_PG"
	dstTableName := srcTableName + "_dst"
	quotedSourceTableName := s.attachSchemaSuffix(`"` + srcTableName + `"`)
	quotedDestTableName := s.attachSchemaSuffix(`"` + dstTableName + `"`)
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 BIGINT
		);
	`, quotedSourceTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_mixed_case_schema_changes_pg"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      s.attachSchemaSuffix(srcTableName),
				DestinationTableIdentifier: s.attachSchemaSuffix(dstTableName),
			},
		},
		SourceName:   e2e.GeneratePostgresPeer(s.t).Name,
		MaxBatchSize: 100,
	}

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert and mutate schema repeatedly.
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	// insert first row.
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1) VALUES (1)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted initial row in the source table")
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize mixed case", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName,
			"id,c1") == nil
	})
	// alter source table, add column c2 and insert another row.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s ADD COLUMN "myC2" BIGINT`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Altered source table, added column myC2")
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1,"myC2") VALUES (2,2)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted row with added myC2 in the source table")

	// verify we got our two rows, if schema did not match up it will error.
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize mixed case schema change", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName,
			"id,c1,\"myC2\"") == nil
	})

	// alter source table, add column c3, drop column c2 and insert another row.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s DROP COLUMN "myC2", ADD COLUMN c3 FLOAT`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Altered source table, dropped column myC2 and added column c3")
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1,c3) VALUES (3,3.5)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted row with added c3 in the source table")

	// verify we got our two rows, if schema did not match up it will error.
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize mixed case schema change", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName,
			"id,c1,c3") == nil
	})
	// alter source table, drop column c3 and insert another row.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s DROP COLUMN c3`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Altered source table, dropped column c3")
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1) VALUES (4)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted row after dropping all columns in the source table")

	// verify we got our two rows, if schema did not match up it will error.
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize mixed case schema change", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName,
			"id,c1") == nil
	})
	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Test_Drop_Column_PG covers dropping a column on the source under the PG type system. The drop is
// propagated into the catalog schema so normalize stops referencing the column, while the
// destination column (and its already-synced data) is deliberately preserved.
func (s PeerFlowE2ETestSuitePG) Test_Drop_Column_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := "test_drop_column_pg"
	dstTableName := srcTableName + "_dst"
	quotedSourceTableName := s.attachSchemaSuffix(srcTableName)
	quotedDestTableName := s.attachSchemaSuffix(dstTableName)
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 BIGINT,
			c2 BIGINT
		);
	`, quotedSourceTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_drop_column_pg"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      s.attachSchemaSuffix(srcTableName),
				DestinationTableIdentifier: s.attachSchemaSuffix(dstTableName),
			},
		},
		SourceName:   e2e.GeneratePostgresPeer(s.t).Name,
		MaxBatchSize: 100,
		System:       protos.TypeSystem_PG,
	}

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1,c2) VALUES (1,10)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted initial row with c2 in the source table")
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize initial row", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1,c2") == nil
	})

	// drop c2 on the source and insert another row.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s DROP COLUMN c2`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Dropped column c2 on the source table")
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1) VALUES (2)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted row after dropping c2 in the source table")

	// normalize must continue working against the remaining columns without a 42703 error.
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize after drop", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1") == nil
	})

	// the destination column is preserved: the pre-drop value is still present and the row inserted
	// after the drop keeps c2 NULL since normalize no longer writes it.
	var preDropC2 pgtype.Int8
	e2e.EnvNoError(s.t, env, s.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf(`SELECT c2 FROM %s WHERE c1 = 1`, quotedDestTableName)).Scan(&preDropC2))
	e2e.EnvTrue(s.t, env, preDropC2.Valid && preDropC2.Int64 == 10)

	var postDropC2 pgtype.Int8
	e2e.EnvNoError(s.t, env, s.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf(`SELECT c2 FROM %s WHERE c1 = 2`, quotedDestTableName)).Scan(&postDropC2))
	e2e.EnvTrue(s.t, env, !postDropC2.Valid)

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Test_Drop_Column_Both_Sides_PG reproduces the production scenario: a column dropped on the source
// is also dropped on the destination. Normalize is catalog-driven, so unless the drop is propagated
// to the catalog the generated statement keeps referencing the now-missing destination column and
// fails with 42703. The drop must reach applySchemaDeltas (not just be detected) for this to pass.
func (s PeerFlowE2ETestSuitePG) Test_Drop_Column_Both_Sides_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := "test_drop_column_both_pg"
	dstTableName := srcTableName + "_dst"
	quotedSourceTableName := s.attachSchemaSuffix(srcTableName)
	quotedDestTableName := s.attachSchemaSuffix(dstTableName)
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 BIGINT,
			c2 BIGINT
		);
	`, quotedSourceTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_drop_column_both_pg"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      s.attachSchemaSuffix(srcTableName),
				DestinationTableIdentifier: s.attachSchemaSuffix(dstTableName),
			},
		},
		SourceName:   e2e.GeneratePostgresPeer(s.t).Name,
		MaxBatchSize: 100,
		System:       protos.TypeSystem_PG,
	}

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1,c2) VALUES (1,10)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize initial row", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1,c2") == nil
	})

	// drop c2 on the source; the catalog must be healed so normalize stops referencing c2.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s DROP COLUMN c2`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1) VALUES (2)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize after source drop", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1") == nil
	})

	// now drop c2 on the destination too. If the catalog still referenced c2 (drop not propagated),
	// the next normalize would fail with 42703; with the drop propagated it keeps working.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s DROP COLUMN c2`, quotedDestTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1) VALUES (3)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize after destination drop", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Test_Add_Drop_Add_Column_PG covers adding, dropping, then re-adding the same column under the PG
// type system. Regardless of how the DDL/DML interleaves across sync batches, the net result must
// converge: the column ends up present and its post-re-add values are normalized.
func (s PeerFlowE2ETestSuitePG) Test_Add_Drop_Add_Column_PG() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := "test_add_drop_add_column_pg"
	dstTableName := srcTableName + "_dst"
	quotedSourceTableName := s.attachSchemaSuffix(srcTableName)
	quotedDestTableName := s.attachSchemaSuffix(dstTableName)
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			c1 BIGINT
		);
	`, quotedSourceTableName))
	require.NoError(s.t, err)

	flowConnConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_add_drop_add_column_pg"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      s.attachSchemaSuffix(srcTableName),
				DestinationTableIdentifier: s.attachSchemaSuffix(dstTableName),
			},
		},
		SourceName:   e2e.GeneratePostgresPeer(s.t).Name,
		MaxBatchSize: 100,
		System:       protos.TypeSystem_PG,
	}

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1) VALUES (1)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted initial row in the source table")
	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize initial row", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1") == nil
	})

	// add a, drop a, add a back-to-back with no interleaved row events, then a single insert.
	// Postgres emits one relation message (reflecting the net schema, where a exists) before the
	// insert, so within a single sync batch the add/drop/add collapses to a net add: no column data
	// is physically lost on the source, and source and destination agree on a.
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s ADD COLUMN a BIGINT`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s DROP COLUMN a`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		ALTER TABLE %s ADD COLUMN a BIGINT`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(c1,a) VALUES (2,20)`, quotedSourceTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Executed same-batch add/drop/add of column a followed by a single insert")

	// net result: column a is present and the new row is normalized through it, with full equality.
	e2e.EnvWaitFor(s.t, env, 2*time.Minute, "normalize after add/drop/add", func() bool {
		return s.comparePGTables(quotedSourceTableName, quotedDestTableName, "id,c1,a") == nil
	})

	// the value inserted after the collapsed add/drop/add flows through the restored column.
	var a pgtype.Int8
	e2e.EnvNoError(s.t, env, s.Conn().QueryRow(s.t.Context(),
		fmt.Sprintf(`SELECT a FROM %s WHERE c1 = 2`, quotedDestTableName)).Scan(&a))
	e2e.EnvTrue(s.t, env, a.Valid && a.Int64 == 20)

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) TestResync(tableName string) {
	srcTableName := "pgresync"
	srcFullName := s.attachSchemaSuffix(fmt.Sprintf("\"%s\"", tableName))
	dstTableName := tableName

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			key TEXT NOT NULL,
			"excludedColumn" TEXT
		);
	`, srcFullName))
	require.NoError(s.t, err)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf("INSERT INTO %s (key, \"excludedColumn\") VALUES ('init','excluded')", srcFullName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: s.attachSuffix(srcTableName),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      s.attachSchemaSuffix(tableName),
				DestinationTableIdentifier: dstTableName,
				Exclude:                    []string{"excludedColumn"},
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,\"key\"")

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf("INSERT INTO %s (key, \"excludedColumn\") VALUES ('cdc','excluded')", srcFullName))
	require.NoError(s.t, err)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,\"key\"")

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)

	env = e2e.ExecuteDropFlow(s.t.Context(), tc, flowConnConfig)
	e2e.EnvWaitForFinished(s.t, env, 3*time.Minute)

	flowConnConfig.Resync = true
	env = e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,\"key\"")
	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Other_Schema_Enums() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_enum_flow")
	dstTableName := s.attachSchemaSuffix("test_enum_flow_dst")

	// Create a mixed case schema for the enum
	enumSchema := fmt.Sprintf("\"EnumSchema_%s\"", s.suffix)
	_, err := s.Conn().Exec(s.t.Context(), "CREATE SCHEMA IF NOT EXISTS "+enumSchema)
	require.NoError(s.t, err)

	// Create a mixed case enum in the custom schema
	createMoodEnum := fmt.Sprintf("CREATE TYPE %s.\"MoodType\" AS ENUM ('happy', 'sad', 'angry');", enumSchema)
	_, enumErr := s.Conn().Exec(s.t.Context(), createMoodEnum)
	if enumErr != nil &&
		!shared.IsSQLStateError(enumErr, pgerrcode.DuplicateObject, pgerrcode.UniqueViolation) {
		require.NoError(s.t, enumErr)
	}
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			my_mood %s."MoodType",
			my_null_mood %s."MoodType",
			moods %s."MoodType"[]
		);
	`, srcTableName, enumSchema, enumSchema, enumSchema))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix("test_enum_flow"),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.MaxBatchSize = 100
	flowConnConfig.System = protos.TypeSystem_PG

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	_, err = s.Conn().Exec(s.t.Context(),
		fmt.Sprintf(`INSERT INTO %s(my_mood, my_null_mood, moods) VALUES ('happy',null,'{happy,angry}')`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted enums into the source table")
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize enum", func() bool {
		return s.checkEnums(srcTableName, dstTableName) == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_Table_With_Excluded_PK_And_ReplicaIdentityFull() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName := s.attachSchemaSuffix("test_excluded_pk_replfull")
	dstTableName := s.attachSchemaSuffix("test_excluded_pk_replfull_dst")

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			message TEXT NOT NULL UNIQUE,
			updated_at TIMESTAMPTZ
		);
		CREATE UNIQUE INDEX test_excluded_pk_replfull_message_idx ON %s(message);
		ALTER TABLE %s REPLICA IDENTITY USING INDEX test_excluded_pk_replfull_message_idx;
	`, srcTableName, srcTableName, srcTableName))
	require.NoError(s.t, err)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
			message TEXT NOT NULL UNIQUE,
			updated_at TIMESTAMPTZ
		);
	`, dstTableName))
	require.NoError(s.t, err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: s.attachSuffix("test_excluded_pk_replfull"),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName,
				DestinationTableIdentifier: dstTableName,
				Exclude:                    []string{"id"},
			},
		},
		Destination: s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.System = protos.TypeSystem_PG
	flowConnConfig.SyncedAtColName = ""
	flowConnConfig.SoftDeleteColName = ""
	flowConnConfig.MaxBatchSize = 100

	env := e2e.ExecutePeerflow(s.t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %s(message, updated_at) VALUES ('initial message', NOW())`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Inserted initial row into the source table")

	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize insert", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "message,updated_at") == nil
	})

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		UPDATE %s SET updated_at = NOW() WHERE message = 'initial message'`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	s.t.Log("Updated row in the source table")

	e2e.EnvWaitFor(s.t, env, 1*time.Minute, "normalize update", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "message") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Swapping values of a non-deferrable unique column needs an intermediate state.
// MERGE of the batch-final rows applies them one at a time and hits the unique index:
// ERROR: duplicate key value violates unique constraint (SQLSTATE 23505)
func (s PeerFlowE2ETestSuitePG) Test_Unique_Swap_PG() {
	srcTableName := s.attachSchemaSuffix("test_unique_swap")
	dstTableName := s.attachSchemaSuffix("test_unique_swap_dst")

	for _, table := range []string{srcTableName, dstTableName} {
		_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS %s (
				id INT PRIMARY KEY,
				code TEXT NOT NULL UNIQUE
			);`, table))
		require.NoError(s.t, err)
	}

	env := s.startMigrationFlow("test_unique_swap", srcTableName, dstTableName)

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		`INSERT INTO %s(id,code) VALUES (1,'a'),(2,'b'),(3,'c')`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize inserts", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,code") == nil
	})

	s.execInTx(env, srcTableName,
		`UPDATE %s SET code='tmp' WHERE id=1`,
		`UPDATE %s SET code='a' WHERE id=2`,
		`UPDATE %s SET code='b' WHERE id=1`,
	)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize swap", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, "id,code") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// startMigrationFlow starts a PG to PG mirror the way a migration runs it:
// PG type system and no _PEERDB_SYNCED_AT / _PEERDB_IS_DELETED columns.
func (s PeerFlowE2ETestSuitePG) startMigrationFlow(flowName, srcTableName, dstTableName string) e2e.WorkflowRun {
	tc := e2e.NewTemporalClient(s.t)
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      s.attachSuffix(flowName),
		TableNameMapping: map[string]string{srcTableName: dstTableName},
		Destination:      s.Peer().Name,
	}
	config := connectionGen.GenerateFlowConnectionConfigs(s)
	config.System = protos.TypeSystem_PG
	config.SyncedAtColName = ""
	config.SoftDeleteColName = ""
	config.MaxBatchSize = 100
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)
	return env
}

// execInTx runs the statements, each formatted with table, in one source transaction so they land in one batch.
func (s PeerFlowE2ETestSuitePG) execInTx(env e2e.WorkflowRun, table string, stmts ...string) {
	tx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)
	for _, stmt := range stmts {
		_, err = tx.Exec(s.t.Context(), fmt.Sprintf(stmt, table))
		e2e.EnvNoError(s.t, env, err)
	}
	e2e.EnvNoError(s.t, env, tx.Commit(s.t.Context()))
}

// compareTablesWithDuplicates is comparePGTables for tables that can hold identical rows: EXCEPT ALL counts them.
func (s PeerFlowE2ETestSuitePG) compareTablesWithDuplicates(srcTableName, dstTableName, selector string) error {
	var diff int64
	if err := s.Conn().QueryRow(s.t.Context(), fmt.Sprintf(
		`SELECT count(*) FROM ((SELECT %[1]s FROM %[2]s EXCEPT ALL SELECT %[1]s FROM %[3]s)
		UNION ALL (SELECT %[1]s FROM %[3]s EXCEPT ALL SELECT %[1]s FROM %[2]s)) d`,
		selector, srcTableName, dstTableName)).Scan(&diff); err != nil {
		return err
	}
	if diff != 0 {
		return fmt.Errorf("%d rows differ between %s and %s", diff, srcTableName, dstTableName)
	}
	return nil
}

// A primary key move makes the batch replay in source order. One transaction mixes it with inserts,
// updates that leave a TOAST column unchanged, an explicit NULL, update-then-delete, and delete-then-reinsert.
func (s PeerFlowE2ETestSuitePG) Test_Migration_Ordered_Mixed_Tx_Toast_PG() {
	srcTableName := s.attachSchemaSuffix("test_mig_mixed_toast")
	dstTableName := s.attachSchemaSuffix("test_mig_mixed_toast_dst")
	const cols = "id,c,note,big"

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY,
			c INT NOT NULL,
			note TEXT,
			big TEXT NOT NULL
		);`, srcTableName))
	require.NoError(s.t, err)

	env := s.startMigrationFlow("test_mig_mixed_toast", srcTableName, dstTableName)

	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		`INSERT INTO %s(id,c,note,big) SELECT i,i,'n'||i,random_string(9000) FROM generate_series(1,6) i`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize inserts", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, cols) == nil
	})

	s.execInTx(env, srcTableName,
		`INSERT INTO %s(id,c,note,big) VALUES (7,7,'n7',random_string(9000))`,
		`UPDATE %s SET c=c+10 WHERE id=1`,
		`UPDATE %s SET id=102,big=random_string(9000) WHERE id=2`,
		`UPDATE %s SET c=c+1 WHERE id=102`,
		`DELETE FROM %s WHERE id=3`,
		`INSERT INTO %s(id,c,note,big) VALUES (3,33,'again',random_string(9000))`,
		`UPDATE %s SET note=NULL WHERE id=4`,
		`UPDATE %s SET c=c+1 WHERE id=5`,
		`DELETE FROM %s WHERE id=5`,
	)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize mixed transaction", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, cols) == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// Shifting a non-deferrable unique column through negative values over several transactions passes through states
// a batch-final MERGE can't reach, so it falls back to replaying in source order; TOAST values stay unchanged.
func (s PeerFlowE2ETestSuitePG) Test_Migration_Ordered_Unique_Shift_Multi_Tx_Toast_PG() {
	srcTableName := s.attachSchemaSuffix("test_mig_shift_toast")
	dstTableName := s.attachSchemaSuffix("test_mig_shift_toast_dst")
	const cols = "id,pos,big"

	for _, table := range []string{srcTableName, dstTableName} {
		_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS %s (
				id INT PRIMARY KEY,
				pos INT NOT NULL UNIQUE,
				big TEXT NOT NULL
			);`, table))
		require.NoError(s.t, err)
	}

	env := s.startMigrationFlow("test_mig_shift_toast", srcTableName, dstTableName)

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(
		`INSERT INTO %s(id,pos,big) SELECT i,i,random_string(9000) FROM generate_series(1,3) i`, srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize inserts", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, cols) == nil
	})

	s.execInTx(env, srcTableName, `UPDATE %s SET pos=-pos`)
	s.execInTx(env, srcTableName, `UPDATE %s SET pos=-pos+1`)
	s.execInTx(env, srcTableName,
		`INSERT INTO %s(id,pos,big) VALUES (4,1,random_string(9000))`,
		`DELETE FROM %s WHERE id=2`,
	)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize shift", func() bool {
		return s.comparePGTables(srcTableName, dstTableName, cols) == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

// A REPLICA IDENTITY FULL table without a primary key is replayed by whole old row: one of two identical rows is
// deleted, rows whose old values include NULL are found, and a TOAST value left unchanged is kept.
func (s PeerFlowE2ETestSuitePG) Test_Migration_Ordered_ReplIdent_Full_No_PKey_PG() {
	srcTableName := s.attachSchemaSuffix("test_mig_full_nopk")
	dstTableName := s.attachSchemaSuffix("test_mig_full_nopk_dst")
	const cols = "id,v,big"

	// the destination is in the same (published) database in this suite, and a published table without a
	// primary key rejects DELETE unless it has a replica identity, so create it up front with one
	for _, table := range []string{srcTableName, dstTableName} {
		_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS %[1]s (
				id INT,
				v TEXT,
				big TEXT
			);
			ALTER TABLE %[1]s REPLICA IDENTITY FULL;`, table))
		require.NoError(s.t, err)
	}

	env := s.startMigrationFlow("test_mig_full_nopk", srcTableName, dstTableName)

	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		INSERT INTO %[1]s(id,v,big) SELECT 1,'a',s FROM (SELECT random_string(9000) s) r, generate_series(1,2);
		INSERT INTO %[1]s(id,v,big) VALUES (2,NULL,random_string(9000)),(3,'c',random_string(9000)),(6,'f',NULL)`,
		srcTableName))
	e2e.EnvNoError(s.t, env, err)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize inserts", func() bool {
		return s.compareTablesWithDuplicates(srcTableName, dstTableName, cols) == nil
	})

	s.execInTx(env, srcTableName,
		`DELETE FROM %s WHERE ctid = (SELECT ctid FROM %[1]s WHERE id=1 LIMIT 1)`,
		`UPDATE %s SET v='z' WHERE id=2`,
		`UPDATE %s SET id=4 WHERE id=3`,
		`UPDATE %s SET v=NULL WHERE id=6`,
		`INSERT INTO %s(id,v,big) VALUES (5,NULL,'small')`,
	)

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "normalize replica identity full changes", func() bool {
		return s.compareTablesWithDuplicates(srcTableName, dstTableName, cols) == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}

func (s PeerFlowE2ETestSuitePG) Test_PG_PG_Target_Foreign_Keys() {
	tc := e2e.NewTemporalClient(s.t)

	srcTableName1 := s.attachSchemaSuffix("test_pg_pg_fk_src_1")
	dstTableName1 := s.attachSchemaSuffix("test_pg_pg_fk_dst_1")
	srcTableName2 := s.attachSchemaSuffix("test_pg_pg_fk_src_2")
	dstTableName2 := s.attachSchemaSuffix("test_pg_pg_fk_dst_2")

	// Source parent table
	_, err := s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			val TEXT NOT NULL
		)`, srcTableName1))
	require.NoError(s.t, err)

	// Source child table with FK referencing parent
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			parent_id BIGINT NOT NULL REFERENCES %s(id),
			val TEXT NOT NULL
		)`, srcTableName2, srcTableName1))
	require.NoError(s.t, err)

	// Destination parent table
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			val TEXT NOT NULL
		)`, dstTableName1))
	require.NoError(s.t, err)

	// Destination child table with FK referencing destination parent
	_, err = s.Conn().Exec(s.t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			parent_id BIGINT NOT NULL REFERENCES %s(id),
			val TEXT NOT NULL
		)`, dstTableName2, dstTableName1))
	require.NoError(s.t, err)

	// Insert rows only into the child table, bypassing FK checks via session_replication_role
	rowsTx, err := s.Conn().Begin(s.t.Context())
	require.NoError(s.t, err)
	_, err = rowsTx.Exec(s.t.Context(), "SET LOCAL session_replication_role = 'replica'")
	require.NoError(s.t, err)
	for i := range 5 {
		_, err = rowsTx.Exec(s.t.Context(), fmt.Sprintf(
			`INSERT INTO %s(parent_id, val) VALUES ($1, $2)`, srcTableName2), int64(i+100), fmt.Sprintf("child_val_%d", i))
		require.NoError(s.t, err)
	}
	require.NoError(s.t, rowsTx.Commit(s.t.Context()))

	config := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_pg_pg_fk"),
		DestinationName: s.Peer().Name,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      srcTableName1,
				DestinationTableIdentifier: dstTableName1,
			},
			{
				SourceTableIdentifier:      srcTableName2,
				DestinationTableIdentifier: dstTableName2,
			},
		},
		SourceName:        e2e.GeneratePostgresPeer(s.t).Name,
		MaxBatchSize:      100,
		DoInitialSnapshot: true,
		System:            protos.TypeSystem_PG,
		SoftDeleteColName: "",
		SyncedAtColName:   "",
	}

	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)

	// Verify initial load replicated the child table rows despite FK constraint on destination
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "wait for child table initial load", func() bool {
		return s.comparePGTables(srcTableName2, dstTableName2, "id,parent_id,val") == nil
	})

	// Insert more rows via CDC path, again only into child table bypassing FK
	cdcTx, err := s.Conn().Begin(s.t.Context())
	e2e.EnvNoError(s.t, env, err)
	_, err = cdcTx.Exec(s.t.Context(), "SET LOCAL session_replication_role = 'replica'")
	e2e.EnvNoError(s.t, env, err)
	for i := range 5 {
		_, err = cdcTx.Exec(s.t.Context(), fmt.Sprintf(
			`INSERT INTO %s(parent_id, val) VALUES ($1, $2)`, srcTableName2), int64(i+200), fmt.Sprintf("cdc_child_val_%d", i))
		e2e.EnvNoError(s.t, env, err)
	}
	e2e.EnvNoError(s.t, env, cdcTx.Commit(s.t.Context()))

	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "wait for child table cdc", func() bool {
		return s.comparePGTables(srcTableName2, dstTableName2, "id,parent_id,val") == nil
	})

	env.Cancel(s.t.Context())
	e2e.RequireEnvCanceled(s.t, env)
}
