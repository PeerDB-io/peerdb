package connpostgres

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddlhooks"
	"github.com/PeerDB-io/peerdb/flow/model"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
)

const fakeDDLPrefix = "fake_ddl"

// fakeDDLSource reads "ok:<payload>" as a message about relid 10 and 20; anything else is a
// message it cannot read.
type fakeDDLSource struct{ ddlhooks.Source }

func (fakeDDLSource) MessagePrefix() string { return fakeDDLPrefix }

func (fakeDDLSource) Decode(_ context.Context, _ *pgx.Conn, content []byte, _ []uint32) (ddlhooks.Decoded, error) {
	if payload, ok := bytes.CutPrefix(content, []byte("ok:")); ok {
		return ddlhooks.Decoded{CommandTag: "ALTER TABLE", Payload: payload, RelIDs: []uint32{10, 20}}, nil
	}
	return ddlhooks.Decoded{}, errors.New("not a captured DDL message")
}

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
	previous := ddlhooks.Get()
	ddlhooks.Register(fakeDDLSource{})
	t.Cleanup(func() { ddlhooks.Register(previous) })

	process := func(p *PostgresCDCSource, data []byte) (model.Record[model.RecordItems], error) {
		xld := pglogrepl.XLogData{WALStart: 0x10, ServerWALEnd: 0x20, WALData: data}
		return processMessage(t.Context(), p, model.NewCDCStream[model.RecordItems](0), xld, xld.WALStart, 0,
			qProcessor{}, map[string]struct{}{})
	}

	p := newTestCDCSource(t)
	p.customTypeMapping = map[uint32]pkg_pg.CustomDataType{} // no connection to fetch it from
	p.replicateDDL = true
	p.srcTableIDNameMapping = map[uint32]string{10: "app.t1"}
	rec, err := process(p, ddlMessage(fakeDDLPrefix, []byte(`ok:{"v": 1}`)))
	require.NoError(t, err)
	ddlRec, ok := rec.(*model.DDLRecord[model.RecordItems])
	require.True(t, ok, "got %T", rec)
	require.JSONEq(t, `{"v": 1}`, ddlRec.Payload)
	require.Equal(t, int64(0x10), ddlRec.CheckpointID)
	require.Equal(t, map[uint32]string{10: "app.t1"}, ddlRec.MirroredTables, "only mirrored relids are kept")

	// a message this PeerDB cannot read stops the pull, rather than losing its DDL
	_, err = process(p, ddlMessage(fakeDDLPrefix, []byte(`garbage`)))
	require.ErrorContains(t, err, "not a captured DDL message")

	// other prefixes, and mirrors that do not replicate DDL, get ordinary MessageRecords
	rec, err = process(p, ddlMessage("other", []byte(`ok:{}`)))
	require.NoError(t, err)
	require.IsType(t, &model.MessageRecord[model.RecordItems]{}, rec)
	p.replicateDDL = false
	rec, err = process(p, ddlMessage(fakeDDLPrefix, []byte(`ok:{}`)))
	require.NoError(t, err)
	require.IsType(t, &model.MessageRecord[model.RecordItems]{}, rec)

	// without an implementation, DDL replication is unavailable
	ddlhooks.Register(nil)
	_, err = (&PostgresConnector{}).DDLCaptureInstallation(t.Context())
	require.ErrorIs(t, err, errDDLReplicationUnavailable)
}
