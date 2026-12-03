package connpostgres

import (
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// Every statement normalize can generate for a table must read only the DDL segment's raw rows:
// each read of the raw table is narrowed.
func TestRestrictToDDLSegment(t *testing.T) {
	const rawTable = "_peerdb_raw_job"
	rawReads := regexp.MustCompile(`_peerdb_internal\.` + rawTable + `\b`)
	for _, system := range []protos.TypeSystem{protos.TypeSystem_Q, protos.TypeSystem_PG} {
		for _, supportsMerge := range []bool{true, false} {
			gen := normalizeStmtGenerator{
				Logger:       log.NewStructuredLogger(slog.Default()),
				rawTableName: rawTable,
				tableSchemaMapping: map[string]*protos.TableSchema{"public.t": {
					System:            system,
					PrimaryKeyColumns: []string{"id"},
					Columns: []*protos.FieldDescription{
						{Name: "id", Type: "int8", TypeModifier: -1},
						{Name: "v", Type: "text", TypeModifier: -1, Nullable: true},
					},
				}},
				unchangedToastColumnsMap: map[string][]string{"public.t": {""}},
				peerdbCols:               &protos.PeerDBColumns{SyncedAtColName: "_peerdb_synced_at"},
				metadataSchema:           "_peerdb_internal",
				supportsMerge:            supportsMerge,
			}
			statements := gen.generateNormalizeStatements("public.t")
			if system == protos.TypeSystem_PG {
				statements = append(statements,
					gen.generateOrderedStatement("public.t"), gen.generateMergeOrReplayStatement("public.t"))
			}
			for _, stmt := range statements {
				narrowed, err := restrictToDDLSegment(stmt, 3)
				require.NoError(t, err)
				reads := len(rawReads.FindAllStringIndex(stmt, -1))
				require.Positive(t, reads)
				require.Equal(t, reads, strings.Count(narrowed, ddl.SeqColumn+" = 3)"),
					"every read of the raw table must be narrowed:\n%s", narrowed)
			}
		}
	}

	_, err := restrictToDDLSegment("SELECT 1", 0)
	require.Error(t, err)
}
