package connmongo

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/PeerDB-io/peerdb/flow/alerting"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

func rawDoc(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	require.NoError(t, err)
	return bson.Raw(b)
}

func TestBuildKnownFieldSet(t *testing.T) {
	known := buildKnownFieldSet([]*protos.ColumnSetting{
		{SourceName: "status", DestinationName: "status", DestinationType: "string"},
		{SourceName: "meta.addedSource.source", DestinationName: "added_source", DestinationType: "string"},
		{SourceName: ""},
	})
	require.Contains(t, known, DefaultDocumentKeyColumnName) // _id is always known
	require.Contains(t, known, "status")
	require.Contains(t, known, "meta") // nested path contributes its top-level segment
	require.NotContains(t, known, "added_source")
}

func TestCheckForUnmappedFields(t *testing.T) {
	c := &MongoConnector{logger: internal.LoggerFromCtx(t.Context())}
	known := buildKnownFieldSet([]*protos.ColumnSetting{
		{SourceName: "status", DestinationType: "string"},
		{SourceName: "sequence", DestinationType: "int64"},
	})
	reported := make(map[string]struct{})

	fullyMapped := rawDoc(t, bson.D{{Key: "_id", Value: "a"}, {Key: "status", Value: "x"}, {Key: "sequence", Value: int64(1)}})
	require.NoError(t, c.checkForUnmappedFields(fullyMapped, known, reported, "db.coll"))

	withNewField := rawDoc(t, bson.D{{Key: "_id", Value: "b"}, {Key: "status", Value: "x"}, {Key: "surprise", Value: 7}})
	err := c.checkForUnmappedFields(withNewField, known, reported, "db.coll")
	require.Error(t, err)

	var unmapped *exceptions.MongoUnmappedFieldError
	require.ErrorAs(t, err, &unmapped)
	require.Equal(t, "surprise", unmapped.Field)
	require.Equal(t, "db.coll", unmapped.Table)
	require.Contains(t, reported, "surprise") // memoized so it is logged only once

	errorClass, errInfo := alerting.GetErrorClass(t.Context(), err)
	require.Equal(t, alerting.NotifyUser, errorClass.ErrorAction())
	require.Equal(t, "surprise", errInfo.AdditionalAttributes[alerting.ErrorAttributeKeyColumn])
}
