package connpostgres

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// TestWrapNonObjectJSONResolvesDomains checks that a domain over json/jsonb wraps like its base type, as
// the decoder resolves it to that type, while other columns and domains never wrap.
func TestWrapNonObjectJSONResolvesDomains(t *testing.T) {
	t.Parallel()

	const jsonbDomainOID, textDomainOID uint32 = 70001, 70002
	customTypes := map[uint32]pkg_pg.CustomDataType{
		jsonbDomainOID: {Name: "jdoc", BaseOID: pgtype.JSONBOID},
		textDomainOID:  {Name: "tdoc", BaseOID: pgtype.TextOID},
	}
	flags := []string{shared.Flag_ClickHouseJSONSupported}
	version := shared.InternalVersion_Latest

	require.True(t, shouldWrapJSONColumn(pgtype.JSONBOID, "j", customTypes, flags, version, true, nil))
	require.True(t, shouldWrapJSONColumn(jsonbDomainOID, "j", customTypes, flags, version, true, nil))
	require.False(t, shouldWrapJSONColumn(textDomainOID, "t", customTypes, flags, version, true, nil))
	require.False(t, shouldWrapJSONColumn(pgtype.TextOID, "t", customTypes, flags, version, true, nil))
	require.False(t, shouldWrapJSONColumn(jsonbDomainOID, "j", nil, flags, version, true, nil))
}

// TestShouldWrapNonObjectJSONArrays checks when json[]/jsonb[] elements wrap: for an Array override, or by default.
func TestShouldWrapNonObjectJSONArrays(t *testing.T) {
	t.Parallel()

	flags := []string{shared.Flag_ClickHouseJSONSupported}
	latest := shared.InternalVersion_Latest
	beforeWrap := shared.InternalVersion_WrapJSONArrayElements - 1
	beforeDefault := shared.InternalVersion_JSONArrayAsArrayJSON - 1
	arrayOverride := []*protos.ColumnSetting{{SourceName: "j", DestinationType: "Array(JSON)"}}
	nullableArrayOverride := []*protos.ColumnSetting{{SourceName: "j", DestinationType: "Array(Nullable(JSON))"}}
	stringOverride := []*protos.ColumnSetting{{SourceName: "j", DestinationType: "String"}}

	// explicit destination types
	require.True(t, shouldWrapJSONColumn(pgtype.JSONArrayOID, "j", nil, flags, latest, true, arrayOverride))
	require.True(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, latest, false, arrayOverride))
	require.True(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, latest, false, nullableArrayOverride))
	require.True(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, beforeDefault, false, arrayOverride))
	require.False(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, beforeWrap, true, arrayOverride))
	require.False(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, latest, true, stringOverride))
	require.False(t, shouldWrapJSONColumn(pgtype.TextArrayOID, "j", nil, flags, latest, true, arrayOverride))

	// the default mapping
	require.True(t, shouldWrapJSONColumn(pgtype.JSONArrayOID, "j", nil, flags, latest, true, nil))
	require.True(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, latest, true, nil))
	require.False(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, latest, false, nil))
	require.False(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, flags, beforeDefault, true, nil))
	require.False(t, shouldWrapJSONColumn(pgtype.JSONBArrayOID, "j", nil, nil, latest, true, nil))
	require.False(t, shouldWrapJSONColumn(pgtype.TextArrayOID, "j", nil, flags, latest, true, nil))

	// a domain over jsonb[] wraps like jsonb[]: CDC sees the domain OID, the snapshot sees the base type's
	const jsonbArrayDomainOID uint32 = 70003
	domains := map[uint32]pkg_pg.CustomDataType{jsonbArrayDomainOID: {Name: "jdocs", BaseOID: pgtype.JSONBArrayOID}}
	require.True(t, shouldWrapJSONColumn(jsonbArrayDomainOID, "j", domains, flags, latest, true, arrayOverride))
	require.True(t, shouldWrapJSONColumn(jsonbArrayDomainOID, "j", domains, flags, latest, true, nil))
	require.False(t, shouldWrapJSONColumn(jsonbArrayDomainOID, "j", domains, flags, latest, true, stringOverride))
	require.False(t, shouldWrapJSONColumn(jsonbArrayDomainOID, "j", domains, flags, beforeDefault, true, nil))
}

func newTestCDCSource(t *testing.T) *PostgresCDCSource {
	t.Helper()
	return &PostgresCDCSource{
		PostgresConnector: &PostgresConnector{},
		otelManager:       &otel_metrics.OtelManager{},
	}
}

func TestProcessMessageInvalidMessage(t *testing.T) {
	t.Parallel()

	p := newTestCDCSource(t)
	batch := model.NewCDCStream[model.RecordItems](0)

	xld := pglogrepl.XLogData{
		WALStart:     pglogrepl.LSN(0x01),
		ServerWALEnd: pglogrepl.LSN(0x02),
		// 'S' is a v2 Stream Start tag — not handled by pglogrepl.Parse (v1)
		WALData: []byte{'S', 0, 1, 0, 1 /*arbitrary bytes*/},
	}

	rec, err := processMessage(t.Context(), p, batch, xld, xld.WALStart, 0, qProcessor{}, map[string]struct{}{})
	require.Nil(t, rec)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error parsing logical message (msgType=\"S\", walStart=0/1)")
}

// LoggerFromCtx reads the default logger, so this test cannot run in parallel.
func TestInheritanceRelationLogging(t *testing.T) {
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	p := newInheritanceTestCDCSource(t)
	p.replicateDDL = true // only the tuple layout is needed
	batch := model.NewCDCStream[model.RecordItems](0)
	announce := func(id uint32, identity byte) string {
		t.Helper()
		logs.Reset()
		// pgoutput Relation with no columns.
		data := binary.BigEndian.AppendUint32([]byte{'R'}, id)
		data = append(data, "public\x00parent\x00"...)
		data = append(data, identity, 0, 0)
		_, err := processMessage(t.Context(), p, batch, pglogrepl.XLogData{WALData: data}, 1, 0, qProcessor{}, nil)
		require.NoError(t, err)
		return logs.String()
	}

	const info = `level=INFO msg="processing RelationMessage"`
	const remap = `msg="Detected child table in CDC stream, remapping to parent table"`
	require.Contains(t, announce(inhParentRelID, 'd'), info)
	first := announce(inhChildARelID, 'd')
	require.Contains(t, first, `level=DEBUG msg="processing RelationMessage"`)
	require.Contains(t, first, "level=DEBUG "+remap)
	changed := announce(inhChildARelID, 'f')
	require.Contains(t, changed, info)
	require.NotContains(t, changed, remap)

	p.idToRelKindMap[inhParentRelID] = 'p'
	require.Contains(t, announce(inhChildBRelID, 'd'), info)
	p.publishViaPartitionRoot = true
	require.Empty(t, announce(inhChildBRelID, 'd'))
	require.Equal(t, int64(4), p.relationMessages)
	require.Equal(t, int64(3), p.childRelationMessages)
}

func TestInheritanceSkippedDDLLogging(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	var logs strings.Builder
	p.logger = log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	p.otelManager.Metrics.ColumnTypeChangesCounter = noop.Int64Counter{}
	p.tableNameMapping["public.parent"].Exclude["extra"] = struct{}{}

	// The first announcement is at DEBUG, so each warning must identify the child on its own.
	rel := childARelation()
	rel.RelationName = "child_a"
	rel.Columns[0].DataType = pgtype.TextOID
	rel.Columns[3] = relColumn("extra", pgtype.TextOID) // n dropped, extra excluded
	rec, err := processRelationMessage[model.RecordItems](t.Context(), p, 1, rel, inhParentRelID)
	require.NoError(t, err)
	require.Nil(t, rec)

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	require.Len(t, lines, 3)
	require.Contains(t, lines[0], "column type change detected")
	require.Contains(t, lines[1], "reason=excluded")
	require.Contains(t, lines[2], "Detected dropped column")
	for _, line := range lines {
		require.Contains(t, line, "level=WARN")
		require.Contains(t, line, "public.parent")
		require.Contains(t, line, "childRelID=101 childNamespace=tenant_a childRelationName=child_a")
	}
}

// ddlPayload is a captured ALTER TABLE describing relids 10 and 20.
var ddlPayload = fmt.Sprintf(`{"v": %d, "tag": "ALTER TABLE", "tables": [{"oid": "10"}, {"oid": "20"}]}`, ddl.Version)

// ddlMessage encodes a transactional pgoutput 'M' message at LSN 0x10.
func ddlMessage(prefix string, content []byte) []byte {
	b := []byte{'M', 1}
	b = binary.BigEndian.AppendUint64(b, 0x10)
	b = append(b, prefix...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(len(content)))
	return append(b, content...)
}

func TestProcessDDLMessage(t *testing.T) {
	process := func(p *PostgresCDCSource, data []byte) (model.Record[model.RecordItems], error) {
		xld := pglogrepl.XLogData{WALStart: 0x10, ServerWALEnd: 0x20, WALData: data}
		return processMessage(t.Context(), p, model.NewCDCStream[model.RecordItems](0), xld, xld.WALStart, 0,
			qProcessor{}, map[string]struct{}{})
	}

	p := newTestCDCSource(t)
	p.customTypeMapping = map[uint32]pkg_pg.CustomDataType{} // no connection to fetch it from
	p.replicateDDL = true
	p.srcTableIDNameMapping = map[uint32]string{10: "app.t1"}
	rec, err := process(p, ddlMessage(ddl.MessagePrefix, []byte(ddlPayload)))
	require.NoError(t, err)
	ddlRec, ok := rec.(*model.DDLRecord[model.RecordItems])
	require.True(t, ok, "got %T", rec)
	require.JSONEq(t, ddlPayload, ddlRec.Payload)
	require.Equal(t, int64(0x10), ddlRec.CheckpointID)
	require.Equal(t, map[uint32]string{10: "app.t1"}, ddlRec.MirroredTables, "only mirrored relids are kept")

	// a message this PeerDB cannot read stops the pull, rather than losing its DDL
	_, err = process(p, ddlMessage(ddl.MessagePrefix, []byte(`garbage`)))
	require.ErrorContains(t, err, "cannot read the DDL message at LSN 0/10: invalid DDL message")
	// so does a message of another version, captured before an upgrade
	_, err = process(p, ddlMessage(ddl.MessagePrefix, fmt.Appendf(nil, `{"v": %d, "tag": "ALTER TABLE"}`, ddl.Version+1)))
	var ddlErr *exceptions.DDLReplicationError
	require.ErrorAs(t, err, &ddlErr)
	require.True(t, ddlErr.Blocking)
	require.EqualError(t, err, fmt.Sprintf("DDL replication: cannot read the DDL message at LSN 0/10: DDL message version %d,"+
		" this PeerDB understands version %d", ddl.Version+1, ddl.Version))

	// other prefixes, and mirrors that do not replicate DDL, get ordinary MessageRecords
	rec, err = process(p, ddlMessage("other", []byte(ddlPayload)))
	require.NoError(t, err)
	require.IsType(t, &model.MessageRecord[model.RecordItems]{}, rec)
	p.replicateDDL = false
	rec, err = process(p, ddlMessage(ddl.MessagePrefix, []byte(ddlPayload)))
	require.NoError(t, err)
	require.IsType(t, &model.MessageRecord[model.RecordItems]{}, rec)
}

// The child-to-parent map and relkinds ddl.Decoded.FollowHierarchy returns are the ones the pull
// routes rows with from the message on.
func TestProcessDDLMessageFollowsHierarchy(t *testing.T) {
	p := newTestCDCSource(t)
	p.customTypeMapping = map[uint32]pkg_pg.CustomDataType{}
	p.replicateDDL = true
	p.srcTableIDNameMapping = map[uint32]string{10: "App.Parent", 20: "App.Base"}
	p.childToParentRelIDMapping = map[uint32]uint32{11: 10}
	p.idToRelKindMap = map[uint32]byte{30: 'r'}
	p.handleInheritanceForNonPartitionedTables = true
	payload := fmt.Sprintf(`{"v": %d, "tag": "ALTER TABLE", "tables": [
		{"oid": "10", "post": {"relkind": "p", "children": [{"oid": "12"}]}},
		{"oid": "21", "post": {"relkind": "r", "parents": [{"oid": "20"}]}}]}`, ddl.Version)
	xld := pglogrepl.XLogData{WALStart: 0x10, ServerWALEnd: 0x20, WALData: ddlMessage(ddl.MessagePrefix, []byte(payload))}
	_, err := processMessage(t.Context(), p, model.NewCDCStream[model.RecordItems](0), xld, xld.WALStart, 0,
		qProcessor{}, map[string]struct{}{})
	require.NoError(t, err)
	require.Equal(t, map[uint32]uint32{12: 10, 21: 20}, p.childToParentRelIDMapping)
	require.Equal(t, map[uint32]byte{10: 'p', 20: 'r', 30: 'r'}, p.idToRelKindMap)
}

// TestDefaultExprFromPostgresMissingValue feeds in scalar values extracted from attmissingval; want
// is empty for the types and values we decline to translate.
func TestDefaultExprFromPostgresMissingValue(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name              string
		value             string
		qkind             types.QValueKind
		want              string
		wrapNonObjectJSON bool
	}{
		{name: "int", value: "5", qkind: types.QValueKindInt32, want: "5"},
		{name: "int negative", value: "-1", qkind: types.QValueKindInt32, want: "-1"},
		{name: "int max", value: "2147483647", qkind: types.QValueKindInt32, want: "2147483647"},
		{name: "smallint negative", value: "-32768", qkind: types.QValueKindInt16, want: "-32768"},
		{name: "bigint", value: "9223372036854775807", qkind: types.QValueKindInt64, want: "9223372036854775807"},
		{name: "oid", value: "42", qkind: types.QValueKindUInt32, want: "42"},

		{name: "numeric", value: "1.50", qkind: types.QValueKindNumeric, want: "1.50"},
		{name: "double", value: "2.5", qkind: types.QValueKindFloat64, want: "2.5"},
		{name: "real negative", value: "-1.5", qkind: types.QValueKindFloat32, want: "-1.5"},
		{name: "double exponent", value: "1e-05", qkind: types.QValueKindFloat64, want: "1e-05"},

		{name: "bool true", value: "true", qkind: types.QValueKindBoolean, want: "true"},
		{name: "bool false", value: "false", qkind: types.QValueKindBoolean, want: "false"},

		// strings, requoted with SQL doubling for ClickHouse
		{name: "text", value: "hello", qkind: types.QValueKindString, want: "'hello'"},
		{name: "text empty", value: "", qkind: types.QValueKindString, want: "''"},
		{name: "text with quote", value: "it's", qkind: types.QValueKindString, want: "'it''s'"},
		{name: "text with backslash n", value: "\\n", qkind: types.QValueKindString, want: "'\\\\n'"},
		{name: "text with backslash", value: "\\", qkind: types.QValueKindString, want: "'\\\\'"},
		{name: "text with two backslashes", value: "\\\\", qkind: types.QValueKindString, want: "'\\\\\\\\'"},
		{
			name: "text with mixed escapes", value: "\\n\\\\'", qkind: types.QValueKindString,
			want: "'\\\\n\\\\\\\\'''",
		},
		{name: "text with cast text", value: "a::b", qkind: types.QValueKindString, want: "'a::b'"},
		{name: "qchar", value: "x", qkind: types.QValueKindQChar, want: "'x'"},
		{name: "enum", value: "ok", qkind: types.QValueKindEnum, want: "'ok'"},
		{
			name: "uuid", value: "00000000-0000-0000-0000-000000000001", qkind: types.QValueKindUUID,
			want: "'00000000-0000-0000-0000-000000000001'",
		},
		{name: "jsonb", value: `{"a": 1}`, qkind: types.QValueKindJSONB, want: `'{"a": 1}'`},
		{name: "jsonb scalar", value: `"dark"`, qkind: types.QValueKindJSONB, want: `'"dark"'`},
		// native JSON on: non-objects are wrapped, objects are not
		{
			name: "jsonb object wrapped", value: `{"a": 1}`, qkind: types.QValueKindJSONB,
			wrapNonObjectJSON: true, want: `'{"a": 1}'`,
		},
		{
			name: "jsonb scalar wrapped", value: `"dark"`, qkind: types.QValueKindJSONB,
			wrapNonObjectJSON: true, want: `'{"_value":"dark"}'`,
		},
		{
			name: "json array wrapped", value: `[1, 2]`, qkind: types.QValueKindJSON,
			wrapNonObjectJSON: true, want: `'{"_value":[1, 2]}'`,
		},
		{
			name: "text not wrapped", value: `"dark"`, qkind: types.QValueKindString,
			wrapNonObjectJSON: true, want: `'"dark"'`,
		},
		// json arrays: only an Array(JSON) column takes a default, with each element wrapped
		{
			name: "jsonb array wrapped", value: `[{"a": 1}, "dark", 2, null, [1]]`, qkind: types.QValueKindArrayJSONB,
			wrapNonObjectJSON: true,
			want:              `JSONExtract('[{"a": 1},{"_value":"dark"},{"_value":2},{"_value":null},{"_value":[1]}]', 'Array(JSON)')`,
		},
		{
			name: "json empty array wrapped", value: `[]`, qkind: types.QValueKindArrayJSON,
			wrapNonObjectJSON: true, want: `JSONExtract('[]', 'Array(JSON)')`,
		},
		{name: "jsonb array as string column", value: `[{"a": 1}]`, qkind: types.QValueKindArrayJSONB},
		{name: "jsonb array malformed", value: `{"a": 1}`, qkind: types.QValueKindArrayJSONB, wrapNonObjectJSON: true},
		{
			name: "hstore canonicalized", value: `{"z": "<&>", "a": null}`,
			qkind: types.QValueKindHStore, want: `'{"a":null,"z":"\\u003c\\u0026\\u003e"}'`,
		},
		{name: "inet", value: "10.0.0.1", qkind: types.QValueKindINET, want: "'10.0.0.1'"},
		{name: "date", value: "2020-01-02", qkind: types.QValueKindDate, want: "'2020-01-02'"},
		{
			name: "timestamp", value: "2020-01-02T03:04:05.678",
			qkind: types.QValueKindTimestamp, want: "'2020-01-02 03:04:05.678'",
		},
		{
			name: "timestamptz", value: "2020-01-02T01:04:05+00:00",
			qkind: types.QValueKindTimestampTZ, want: "'2020-01-02 01:04:05'",
		},
		{name: "text with backslash b", value: `a\b`, qkind: types.QValueKindString, want: "'a\\\\b'"},
		{name: "text with newline", value: "a\nb", qkind: types.QValueKindString, want: "'a\nb'"},

		// declined: types whose text form does not carry over
		{name: "array", value: "[1,2]", qkind: types.QValueKindArrayInt32},
		{name: "bytea", value: `\x0001`, qkind: types.QValueKindBytes},
		{name: "hstore non-string value", value: `{"a": 1}`, qkind: types.QValueKindHStore},
		{name: "interval", value: "1 day", qkind: types.QValueKindInterval},
		{name: "time", value: "13:14:15", qkind: types.QValueKindTime},
		{name: "point", value: "(1,2)", qkind: types.QValueKindPoint},
		{name: "numeric nan", value: "NaN", qkind: types.QValueKindNumeric},
		{name: "double infinity", value: "Infinity", qkind: types.QValueKindFloat64},
		{
			name: "timestamptz non utc offset", value: "2020-01-02T01:04:05+02:00",
			qkind: types.QValueKindTimestampTZ,
		},
		// declined: value of the wrong shape for the column
		{name: "quoted bool", value: "'true'", qkind: types.QValueKindBoolean},
		{name: "text for number", value: "abc", qkind: types.QValueKindInt32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			literal, ok := defaultExprFromPostgresMissingValue(tc.value, tc.qkind, tc.wrapNonObjectJSON, false, nil)
			require.Equal(t, tc.want != "", ok)
			require.Equal(t, tc.want, literal)
		})
	}
}

func TestProcessUpdateMessageKeepsUnchangedToastOnKeyChange(t *testing.T) {
	t.Parallel()
	p := &PostgresCDCSource{
		PostgresConnector:     &PostgresConnector{logger: log.NewStructuredLogger(slog.Default())},
		srcTableIDNameMapping: map[uint32]string{1: "s.t"},
		tableNameMapping:      map[string]model.SourceTableMapping{"s.t": {Name: "d.t"}},
		relationMessageMapping: model.RelationMessageMapping{1: {RelationID: 1, Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23, Flags: 1}, {Name: "big", DataType: 25},
		}}},
	}
	update := func(oldType uint8, old *pglogrepl.TupleDataColumn) *model.UpdateRecord[model.PgItems] {
		rec, err := processUpdateMessage(p, 0, &pglogrepl.UpdateMessage{
			RelationID: 1, OldTupleType: oldType,
			OldTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{DataType: 't', Data: []byte("1")}, old}},
			NewTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{DataType: 't', Data: []byte("2")}, {DataType: 'u'}}},
		}, pgProcessor{}, nil, map[string]struct{}{})
		require.NoError(t, err)
		return rec.(*model.UpdateRecord[model.PgItems])
	}
	k := update(pglogrepl.UpdateMessageTupleTypeKey, &pglogrepl.TupleDataColumn{DataType: 'n'})
	require.Contains(t, k.UnchangedToastColumns, "big")
	require.NotContains(t, k.NewItems.ColToVal, "big")
	o := update(pglogrepl.UpdateMessageTupleTypeOld, &pglogrepl.TupleDataColumn{DataType: 't', Data: []byte("x")})
	require.NotContains(t, o.UnchangedToastColumns, "big")
	require.Equal(t, []byte("x"), o.NewItems.ColToVal["big"])
}
