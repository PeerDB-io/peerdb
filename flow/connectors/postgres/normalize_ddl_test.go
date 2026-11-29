package connpostgres

import (
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// Every statement normalize can generate for a table must read only the DDL segment's raw rows:
// each read of the raw table, the TRUNCATE subquery's included, is narrowed. Mirrors that don't
// replicate DDL get no segment filter.
func TestDDLSegmentFilter(t *testing.T) {
	const rawTable = "_peerdb_raw_job"
	rawReads := regexp.MustCompile(`_peerdb_internal\.` + rawTable + `\b`)
	segmentFilters := regexp.MustCompile(` AND (x\.|t\.)?_peerdb_ddl_seq = (\$3|_peerdb_apply\.ddl_segment)\b`)
	segment := int32(3)
	for _, system := range []protos.TypeSystem{protos.TypeSystem_Q, protos.TypeSystem_PG} {
		for _, supportsMerge := range []bool{true, false} {
			for _, truncated := range []bool{false, true} {
				for _, ddlSegment := range []*int32{nil, &segment} {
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
						ddlSegment:               ddlSegment,
					}
					if truncated {
						gen.truncated = map[string]struct{}{"public.t": {}}
					}
					statements := gen.generateNormalizeStatements("public.t")
					if system == protos.TypeSystem_PG {
						statements = append(statements,
							gen.generateOrderedStatement("public.t"), gen.generateMergeOrReplayStatement("public.t"))
					}
					for _, stmt := range statements {
						reads := len(rawReads.FindAllStringIndex(stmt, -1))
						require.Equal(t, truncated, strings.Contains(stmt, "max(t._peerdb_timestamp)"), stmt)
						filters := len(segmentFilters.FindAllStringIndex(stmt, -1))
						if ddlSegment == nil {
							require.Zero(t, filters, stmt)
							require.NotContains(t, stmt, normalizeDDLSegmentSetting)
						} else {
							require.Positive(t, reads)
							require.Equal(t, reads, filters, "every read of the raw table must be narrowed:\n%s", stmt)
						}
					}
				}
			}
		}
	}
}
