package e2e

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/PeerDB-io/peerdb/flow/alerting"
	"github.com/PeerDB-io/peerdb/flow/connectors"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// TestMongoErrorsOnUnmappedFieldDuringInitialLoad exercises PEERDB_MONGODB_ERROR_ON_UNMAPPED_FIELD
// against a real MongoDB instance: a fully-mapped collection pulls cleanly, and a document
// carrying a field with no configured column mapping fails the pull with a notify_user error.
func TestMongoErrorsOnUnmappedFieldDuringInitialLoad(t *testing.T) {
	suffix := "mongounmapped"
	source, err := SetupMongo(t, suffix)
	require.NoError(t, err, "failed to setup mongo source")
	defer source.Teardown(t, t.Context(), suffix)

	pullConn, ok := source.Connector().(connectors.QRepPullConnector)
	require.True(t, ok, "mongo connector must implement QRepPullConnector")

	collection := source.AdminClient().Database(GetTestDatabase(suffix)).Collection("statuses")
	watermarkTable := GetTestDatabase(suffix) + ".statuses"

	baseConfig := &protos.QRepConfig{
		FlowJobName:         "test_" + suffix,
		WatermarkTable:      watermarkTable,
		WatermarkColumn:     "_id",
		NumRowsPerPartition: 1000,
		Env:                 map[string]string{"PEERDB_MONGODB_ERROR_ON_UNMAPPED_FIELD": "true"},
		Columns: []*protos.ColumnSetting{
			{SourceName: "status", DestinationName: "status", DestinationType: "string"},
			{SourceName: "sequence", DestinationName: "sequence", DestinationType: "int64"},
		},
	}

	t.Run("fully mapped documents pull cleanly", func(t *testing.T) {
		_, err := collection.InsertMany(t.Context(), []any{
			bson.D{{Key: "_id", Value: "doc-1"}, {Key: "status", Value: "open"}, {Key: "sequence", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "doc-2"}, {Key: "status", Value: "closed"}, {Key: "sequence", Value: int64(2)}},
		})
		require.NoError(t, err, "failed to insert fully mapped documents")

		partitions, err := pullConn.GetQRepPartitions(t.Context(), baseConfig, nil)
		require.NoError(t, err)
		require.NotEmpty(t, partitions)

		otelManager, err := otel_metrics.NewOtelManager(t.Context(), "test", false)
		require.NoError(t, err)

		stream := model.NewQRecordStream(16)
		go func() {
			for range stream.Records {
			}
		}()

		_, _, err = pullConn.PullQRepRecords(t.Context(), shared.CatalogPool{}, otelManager,
			baseConfig, protos.DBType_POSTGRES, partitions[0], stream)
		require.NoError(t, err, "pull must succeed when every field is mapped")
	})

	t.Run("unmapped field fails the pull with a notify_user error", func(t *testing.T) {
		_, err := collection.InsertOne(t.Context(), bson.D{
			{Key: "_id", Value: "doc-3"}, {Key: "status", Value: "open"},
			{Key: "sequence", Value: int64(3)}, {Key: "surpriseField", Value: "unexpected"},
		})
		require.NoError(t, err, "failed to insert document with an unmapped field")

		partitions, err := pullConn.GetQRepPartitions(t.Context(), baseConfig, nil)
		require.NoError(t, err)
		require.NotEmpty(t, partitions)

		otelManager, err := otel_metrics.NewOtelManager(t.Context(), "test", false)
		require.NoError(t, err)

		stream := model.NewQRecordStream(16)
		go func() {
			for range stream.Records {
			}
		}()

		_, _, err = pullConn.PullQRepRecords(t.Context(), shared.CatalogPool{}, otelManager,
			baseConfig, protos.DBType_POSTGRES, partitions[0], stream)
		require.Error(t, err, "pull must fail once an unmapped field is encountered")

		var unmappedFieldErr *exceptions.MongoUnmappedFieldError
		require.ErrorAs(t, err, &unmappedFieldErr)
		require.Equal(t, "surpriseField", unmappedFieldErr.Field)

		errorClass, errInfo := alerting.GetErrorClass(t.Context(), err)
		require.Equal(t, alerting.NotifyUser, errorClass.ErrorAction(),
			"unmapped field error must be classified as notify_user")
		require.Equal(t, "surpriseField", errInfo.AdditionalAttributes[alerting.ErrorAttributeKeyColumn])
	})
}
