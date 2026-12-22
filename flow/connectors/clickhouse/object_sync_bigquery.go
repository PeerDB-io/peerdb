package connclickhouse

import (
	"context"
	"fmt"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// The snapshot inserts BigQuery's Parquet export as is, so these apply what the CDC normalize
// query does to the same columns, or snapshot and CDC rows would differ.
var objectSyncBigQueryExportFieldExpressionConverters = []fieldExpressionConverter{
	bigQueryExportBytesFieldExpressionConverter,
	bigQueryExportClampFieldExpressionConverter,
}

func bigQueryExportBytesFieldExpressionConverter(
	ctx context.Context, config *insertFromTableFunctionConfig, sourceFieldIdentifier string, field types.QField,
) (string, error) {
	if field.Type != types.QValueKindBytes {
		return sourceFieldIdentifier, nil
	}
	format, err := internal.PeerDBBinaryFormat(ctx, config.config.Env)
	if err != nil {
		return "", err
	}
	switch format {
	case internal.BinaryFormatRaw:
		return sourceFieldIdentifier, nil
	case internal.BinaryFormatHex:
		return fmt.Sprintf("hex(%s)", sourceFieldIdentifier), nil
	case internal.BinaryFormatBase64:
		return fmt.Sprintf("base64Encode(%s)", sourceFieldIdentifier), nil
	default:
		return "", fmt.Errorf("unhandled binary format %d", format)
	}
}

// bigQueryExportClampFieldExpressionConverter clamps dates and timestamps to the range CDC
// clamps them to. BigQuery allows years 1 to 9999, and ClickHouse keeps Parquet values outside
// 1900 to 2299 as they are.
func bigQueryExportClampFieldExpressionConverter(
	ctx context.Context, config *insertFromTableFunctionConfig, sourceFieldIdentifier string, field types.QField,
) (string, error) {
	switch field.Type {
	case types.QValueKindDate, types.QValueKindTimestamp, types.QValueKindTimestampTZ,
		types.QValueKindArrayTimestamp, types.QValueKindArrayTimestampTZ:
	default:
		return sourceFieldIdentifier, nil
	}

	nullable, err := internal.PeerDBNullable(ctx, config.config.Env)
	if err != nil {
		return "", err
	}
	clickHouseType, err := resolveClickHouseColumnType(ctx,
		&protos.FieldDescription{Name: field.Name, Type: string(field.Type), Nullable: field.Nullable},
		findColumnSetting(field.Name, config.config.GetColumns()), nullable,
		config.config.Env, config.connector.chVersion, config.config.Flags, config.config.Version, config.config.SourceType)
	if err != nil {
		return "", err
	}

	switch clickHouseType {
	case "Date32", "Nullable(Date32)":
		return clampDates(sourceFieldIdentifier), nil
	case "DateTime64(6)", "Nullable(DateTime64(6))":
		return clampTimestamps(sourceFieldIdentifier), nil
	case "Array(DateTime64(6))", "Array(Nullable(DateTime64(6)))", "Nullable(Array(DateTime64(6)))":
		return fmt.Sprintf("arrayMap(x -> %s, %s)", clampTimestamps("x"), sourceFieldIdentifier), nil
	default:
		return sourceFieldIdentifier, nil
	}
}
