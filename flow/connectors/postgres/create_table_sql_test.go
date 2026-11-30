package connpostgres

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// TestCreateTableSQLGeneratedColumns checks that a source generated column is created generated, with its
// expression, and that a virtual one is stored on a destination older than Postgres 18, which can't do virtual.
func TestCreateTableSQLGeneratedColumns(t *testing.T) {
	schema := &protos.TableSchema{
		System:            protos.TypeSystem_PG,
		NullableEnabled:   true,
		PrimaryKeyColumns: []string{"id"},
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: "int4", TypeModifier: -1},
			{Name: "a", Type: "int4", TypeModifier: -1, Nullable: true},
			{
				Name: "stored", Type: "int4", TypeModifier: -1,
				GeneratedKind: protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_STORED, GeneratedExpr: "(a * 2)",
			},
			{
				Name: "virtual", Type: "text", TypeModifier: -1, Nullable: true,
				GeneratedKind: protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_VIRTUAL, GeneratedExpr: "lower((a)::text)",
			},
		},
	}
	table := &common.QualifiedTable{Namespace: "public", Table: "t"}
	config := &protos.SetupNormalizedTableBatchInput{}

	for _, tc := range []struct {
		name       string
		version    shared.PGVersion
		virtualSQL string
	}{
		{name: "pg18", version: shared.POSTGRES_18, virtualSQL: "VIRTUAL"},
		{name: "pg17", version: shared.POSTGRES_17, virtualSQL: "STORED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, `CREATE TABLE IF NOT EXISTS "public"."t"(`+
				`"id" int4 NOT NULL,`+
				`"a" int4,`+
				`"stored" int4 GENERATED ALWAYS AS ((a * 2)) STORED NOT NULL,`+
				`"virtual" text GENERATED ALWAYS AS (lower((a)::text)) `+tc.virtualSQL+`,`+
				`PRIMARY KEY("id"))`,
				generateCreateTableSQLForNormalizedTable(config, table, schema, tc.version))
		})
	}
}
