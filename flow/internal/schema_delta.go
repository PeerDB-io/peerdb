package internal

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func ApplySchemaDeltasToCatalog(ctx context.Context, catalogPool shared.CatalogPool, flowName string,
	schemaDeltas []*protos.TableSchemaDelta,
) error {
	if len(schemaDeltas) == 0 {
		return nil
	}

	tx, err := catalogPool.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin schema transaction: %w", err)
	}
	defer shared.RollbackTx(tx, LoggerFromCtx(ctx))
	if err := ApplySchemaDeltasToCatalogTx(ctx, tx, flowName, schemaDeltas); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func ApplySchemaDeltasToCatalogTx(ctx context.Context, tx pgx.Tx, flowName string, schemaDeltas []*protos.TableSchemaDelta) error {
	if len(schemaDeltas) == 0 {
		return nil
	}
	logger := LoggerFromCtx(ctx)

	dstTableNamesInDeltas := make([]string, 0, len(schemaDeltas))
	for _, schemaDelta := range schemaDeltas {
		dstTableNamesInDeltas = append(dstTableNamesInDeltas, schemaDelta.DstTableName)
	}

	if err := ReadModifyWriteTableSchemasToCatalogTx(
		ctx,
		tx,
		logger,
		flowName,
		dstTableNamesInDeltas,
		func(schemas map[string]*protos.TableSchema) (map[string]*protos.TableSchema, error) {
			// deep copy to avoid mutating input
			schemasCopy := make(map[string]*protos.TableSchema, len(schemas))
			for tableName, schema := range schemas {
				if schema == nil {
					return nil, fmt.Errorf("failed to deep copy table schema from catalog: table %s has nil schema", tableName)
				}
				schemasCopy[tableName] = proto.CloneOf(schema)
			}

			for _, schemaDelta := range schemaDeltas {
				if schema, exists := schemasCopy[schemaDelta.DstTableName]; exists {
					// Only the PG type system (PG-to-PG mirrors) registers column drops in catalog. Column
					// on destination is not touched
					if droppedColumns := schemaDelta.GetDroppedColumns(); len(droppedColumns) > 0 &&
						schemaDelta.GetSystem() == protos.TypeSystem_PG {
						droppedSet := make(map[string]struct{}, len(droppedColumns))
						for _, droppedCol := range droppedColumns {
							droppedSet[droppedCol] = struct{}{}
						}
						remainingColumns := schema.Columns[:0]
						for _, col := range schema.Columns {
							if _, dropped := droppedSet[col.Name]; dropped {
								logger.Info(fmt.Sprintf("removing dropped column '%s' from catalog schema for table %s",
									col.Name, schemaDelta.DstTableName))
								continue
							}
							remainingColumns = append(remainingColumns, col)
						}
						schema.Columns = remainingColumns
					}

					columnNames := make(map[string]struct{}, len(schema.GetColumns()))
					for _, col := range schema.GetColumns() {
						columnNames[col.Name] = struct{}{}
					}
					for _, newCol := range schemaDelta.GetAddedColumns() {
						// only add columns that don't already exist
						if _, exists := columnNames[newCol.Name]; !exists {
							schema.Columns = append(schema.Columns, newCol)
							columnNames[newCol.Name] = struct{}{}
						} else {
							logger.Warn(fmt.Sprintf("skip adding duplicated column '%s' (type '%s') in table %s",
								newCol.Name, newCol.Type, schemaDelta.DstTableName))
						}
					}
				} else {
					logger.Warn(fmt.Sprintf("skip applying schema delta for table '%s' because it's not in catalog", schemaDelta.DstTableName))
				}
			}
			return schemasCopy, nil
		},
	); err != nil {
		return fmt.Errorf("failed to update table schemas in catalog: %w", err)
	}
	return nil
}
