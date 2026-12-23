package mongo

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

func TestCollectionsWithoutChangeStreams(t *testing.T) {
	t.Parallel()

	tables := []*common.QualifiedTable{
		{Namespace: "db1", Table: "Orders"},
		{Namespace: "db1", Table: "users"},
		{Namespace: "db2", Table: "events"},
	}

	tests := []struct {
		name    string
		enabled []collectionRef
		missing []common.QualifiedTable
	}{
		{
			name:    "nothing enabled",
			enabled: nil,
			missing: []common.QualifiedTable{
				{Namespace: "db1", Table: "Orders"},
				{Namespace: "db1", Table: "users"},
				{Namespace: "db2", Table: "events"},
			},
		},
		{
			name: "every collection enabled individually",
			enabled: []collectionRef{
				{Database: "db1", Collection: "Orders"},
				{Database: "db1", Collection: "users"},
				{Database: "db2", Collection: "events"},
			},
			missing: nil,
		},
		{
			name: "some collections enabled",
			enabled: []collectionRef{
				{Database: "db1", Collection: "Orders"},
				{Database: "db2", Collection: "other"},
			},
			missing: []common.QualifiedTable{
				{Namespace: "db1", Table: "users"},
				{Namespace: "db2", Table: "events"},
			},
		},
		{
			name:    "database-wide entry covers only its database",
			enabled: []collectionRef{{Database: "db1", Collection: ""}},
			missing: []common.QualifiedTable{{Namespace: "db2", Table: "events"}},
		},
		{
			name:    "cluster-wide entry covers every collection",
			enabled: []collectionRef{{Database: "", Collection: ""}},
			missing: nil,
		},
		{
			name: "names are case sensitive",
			enabled: []collectionRef{
				{Database: "db1", Collection: "orders"},
				{Database: "DB2", Collection: ""},
			},
			missing: []common.QualifiedTable{
				{Namespace: "db1", Table: "Orders"},
				{Namespace: "db1", Table: "users"},
				{Namespace: "db2", Table: "events"},
			},
		},
		{
			name:    "same collection name in another database does not count",
			enabled: []collectionRef{{Database: "db3", Collection: "events"}},
			missing: []common.QualifiedTable{
				{Namespace: "db1", Table: "Orders"},
				{Namespace: "db1", Table: "users"},
				{Namespace: "db2", Table: "events"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.missing, collectionsWithoutChangeStreams(tables, tc.enabled))
		})
	}
}

func TestChangeStreamsNotEnabledError(t *testing.T) {
	t.Parallel()

	err := &common.ChangeStreamsNotEnabledError{Tables: []common.QualifiedTable{
		{Namespace: "db1", Table: "Orders"},
		{Namespace: "db2", Table: "events"},
	}}
	require.Equal(t,
		"change streams are not enabled for collections: db1.Orders, db2.events; "+
			`enable them with db.adminCommand({modifyChangeStreams: 1, database: "<db>", collection: "<collection>", enable: true})`,
		err.Error())
}
