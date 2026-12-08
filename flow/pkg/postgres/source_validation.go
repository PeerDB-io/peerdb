package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

const postgres13 = 130000

// SourceTable is validation input for a single mirror table.
type SourceTable struct {
	Table           common.QualifiedTable
	ExcludedColumns []string
}

// SourceTablesConfig holds everything ValidateSourceTables needs. It intentionally avoids
// depending on generated protos so it can be built and called from outside the flow module.
type SourceTablesConfig struct {
	// Publication, when set, must exist and publish every table and selected column.
	Publication string
	Tables      []SourceTable
	// CDC requires every table to have a replica identity.
	CDC bool
}

// SourceValidationErrorKind names the rule a source table broke, so callers can classify
// the failure without this package depending on their error types.
type SourceValidationErrorKind int

const (
	PublicationMissing SourceValidationErrorKind = iota + 1
	PublicationCreateFailed
	TableUnlogged
	TableNotPermanent
	TableIsSystemCatalog
	TableIsPartition
	PartitionedTableNotPublishedViaRoot
	ReplicaIdentityColumnExcluded
	ReplicaIdentityColumnGenerated
	ReplicaIdentityColumnNotInPublication
	ColumnNotInPublication
	NoSelectedColumns
	NoReplicaIdentity
	SelectFailed
)

// SourceValidationError reports the first rule broken by a source table.
// Missing tables and tables outside the publication are reported for all tables at once instead,
// as *common.SourceTablesMissingError and *common.TablesNotInPublicationError.
type SourceValidationError struct {
	// Err is the underlying error of a SelectFailed or a PublicationCreateFailed.
	Err         error
	Publication string
	Column      string
	// Table is empty for PublicationMissing and PublicationCreateFailed.
	Table common.QualifiedTable
	Kind  SourceValidationErrorKind
}

func (e *SourceValidationError) Error() string {
	table := e.Table.Namespace + "." + e.Table.Table
	switch e.Kind {
	case PublicationMissing:
		return fmt.Sprintf("publication %s does not exist", e.Publication)
	case PublicationCreateFailed:
		return fmt.Sprintf("failed to create publication: %v", e.Err)
	case TableUnlogged:
		return fmt.Sprintf("table %s is UNLOGGED and cannot be replicated; run `ALTER TABLE %s SET LOGGED` to make it permanent",
			table, e.Table)
	case TableNotPermanent:
		return fmt.Sprintf("table %s is not a permanent table and cannot be replicated", table)
	case TableIsSystemCatalog:
		return fmt.Sprintf("table %s is a system catalog table and cannot be replicated", table)
	case TableIsPartition:
		return fmt.Sprintf("table %s is a partition child; select the partitioned parent table instead", table)
	case PartitionedTableNotPublishedViaRoot:
		return fmt.Sprintf("table %s is partitioned; publication %s must set publish_via_partition_root=true", table, e.Publication)
	case ReplicaIdentityColumnExcluded:
		return fmt.Sprintf("replident column %s in table %s is not selected for replication", e.Column, table)
	case ReplicaIdentityColumnGenerated:
		return fmt.Sprintf("replident column %s in table %s is generated, table cannot be replicated", e.Column, table)
	case ReplicaIdentityColumnNotInPublication:
		return fmt.Sprintf("replident column %s in table %s is not in selected publication %s, table cannot be replicated",
			e.Column, table, e.Publication)
	case ColumnNotInPublication:
		return fmt.Sprintf("selected column %s in table %s is not in selected publication %s, table cannot be replicated",
			e.Column, table, e.Publication)
	case NoSelectedColumns:
		return fmt.Sprintf("table %s has no selected columns, cannot be replicated", table)
	case NoReplicaIdentity:
		return fmt.Sprintf("table %s doesn't have valid replica identity, cannot be replicated in CDC mode", table)
	case SelectFailed:
		return fmt.Sprintf("failed to validate SELECT for table %s: %v", table, e.Err)
	default:
		return fmt.Sprintf("table %s failed source validation", table)
	}
}

func (e *SourceValidationError) Unwrap() error {
	return e.Err
}

// ValidateSourceTables checks that every table exists, can be replicated, is published by the
// publication along with its selected columns, and can be read by the current user.
// For CDC without a publication it also checks that the current user can create one for the tables,
// by creating a temporary publication and dropping it.
// It returns the selected columns of each table, in the order of cfg.Tables.
// serverVersion is server_version_num.
func ValidateSourceTables(
	ctx context.Context, conn *pgx.Conn, serverVersion int32, cfg SourceTablesConfig,
) ([][]string, error) {
	if len(cfg.Tables) == 0 {
		return nil, nil
	}

	publishViaRoot := true
	if cfg.Publication != "" {
		// publish_via_partition_root was added in PG 13. Before that there is nothing to set,
		// so partitioned tables are not held to it.
		pubViaRoot := "true"
		if serverVersion >= postgres13 {
			pubViaRoot = "pubviaroot"
		}
		if err := conn.QueryRow(ctx,
			"SELECT "+pubViaRoot+" FROM pg_publication WHERE pubname=$1", cfg.Publication,
		).Scan(&publishViaRoot); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, &SourceValidationError{Kind: PublicationMissing, Publication: cfg.Publication}
			}
			return nil, fmt.Errorf("failed to check publication %s: %w", cfg.Publication, err)
		}
	}

	tables := make([]*common.QualifiedTable, len(cfg.Tables))
	for i := range cfg.Tables {
		tables[i] = &cfg.Tables[i].Table
	}
	attributes, err := GetTableColumnAttributes(ctx, conn, serverVersion, cfg.Publication, tables)
	if err != nil {
		return nil, err
	}
	selectedColumns, err := checkSourceTableAttributes(cfg, publishViaRoot, attributes)
	if err != nil {
		return nil, err
	}

	batch := &pgx.Batch{}
	for i, table := range cfg.Tables {
		selector := "*"
		if len(table.ExcludedColumns) != 0 {
			quotedColumns := make([]string, 0, len(selectedColumns[i]))
			for _, column := range selectedColumns[i] {
				quotedColumns = append(quotedColumns, common.QuoteIdentifier(column))
			}
			selector = strings.Join(quotedColumns, ",")
		}
		batch.Queue(fmt.Sprintf("SELECT %s FROM ONLY %s LIMIT 0", selector, table.Table))
	}
	results := conn.SendBatch(ctx, batch)
	defer results.Close()
	for _, table := range cfg.Tables {
		if _, err := results.Exec(); err != nil {
			return nil, &SourceValidationError{Kind: SelectFailed, Table: table.Table, Err: err}
		}
	}
	if err := results.Close(); err != nil {
		return nil, fmt.Errorf("failed to validate SELECT for source tables: %w", err)
	}

	if cfg.CDC && cfg.Publication == "" {
		pubName := "_peerdb_tmp_test_publication_" + common.RandomString(5)
		tableNames := make([]string, 0, len(cfg.Tables))
		for _, table := range cfg.Tables {
			tableNames = append(tableNames, table.Table.String())
		}
		createPublication := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pubName, strings.Join(tableNames, ", "))
		if serverVersion >= postgres13 {
			createPublication += " WITH (publish_via_partition_root=true)"
		}
		if _, err := conn.Exec(ctx, createPublication); err != nil {
			return nil, &SourceValidationError{Kind: PublicationCreateFailed, Err: err}
		}
		if _, err := conn.Exec(ctx, "DROP PUBLICATION "+pubName); err != nil {
			return nil, fmt.Errorf("failed to drop publication %s: %w", pubName, err)
		}
	}
	return selectedColumns, nil
}

// checkSourceTableAttributes applies the rules that need no further queries.
// publishViaRoot is the publication's publish_via_partition_root.
func checkSourceTableAttributes(
	cfg SourceTablesConfig, publishViaRoot bool, attributes []TableColumnAttributes,
) ([][]string, error) {
	columnsByTable := make(map[common.QualifiedTable][]TableColumnAttributes, len(cfg.Tables))
	for _, attribute := range attributes {
		table := common.QualifiedTable{Namespace: attribute.Schema, Table: attribute.Table}
		columnsByTable[table] = append(columnsByTable[table], attribute)
	}

	var missing []common.QualifiedTable
	for _, table := range cfg.Tables {
		if len(columnsByTable[table.Table]) == 0 {
			missing = append(missing, table.Table)
		}
	}
	if len(missing) != 0 {
		return nil, common.NewSourceTablesMissingError(missing)
	}

	var notInPublication []common.QualifiedTable
	for _, table := range cfg.Tables {
		attribute := columnsByTable[table.Table][0]
		var kind SourceValidationErrorKind
		switch {
		case attribute.TablePersistence == "u":
			kind = TableUnlogged
		case attribute.TablePersistence != "p":
			kind = TableNotPermanent
		case attribute.TableIsSystem:
			kind = TableIsSystemCatalog
		case attribute.TableIsPartition:
			kind = TableIsPartition
		}
		if kind != 0 {
			return nil, &SourceValidationError{Kind: kind, Table: table.Table}
		}
		if !attribute.TableInPublication {
			notInPublication = append(notInPublication, table.Table)
		}
	}
	if len(notInPublication) != 0 {
		return nil, common.NewTablesNotInPublicationError(cfg.Publication, notInPublication)
	}

	selectedColumns := make([][]string, 0, len(cfg.Tables))
	for _, table := range cfg.Tables {
		columns := columnsByTable[table.Table]
		tableError := func(kind SourceValidationErrorKind, column string) error {
			return &SourceValidationError{Kind: kind, Table: table.Table, Column: column, Publication: cfg.Publication}
		}
		if columns[0].TableIsPartitioned && !publishViaRoot {
			return nil, tableError(PartitionedTableNotPublishedViaRoot, "")
		}

		var hasReplicaIdentity bool
		tableColumns := make([]string, 0, len(columns))
		for _, column := range columns {
			selected := !slices.Contains(table.ExcludedColumns, column.Column)
			switch {
			case column.IsReplicaIdentity && !selected:
				return nil, tableError(ReplicaIdentityColumnExcluded, column.Column)
			case column.IsReplicaIdentity && column.IsGenerated:
				return nil, tableError(ReplicaIdentityColumnGenerated, column.Column)
			case column.IsReplicaIdentity && !column.ColumnInPublication:
				return nil, tableError(ReplicaIdentityColumnNotInPublication, column.Column)
			case selected && !column.ColumnInPublication:
				return nil, tableError(ColumnNotInPublication, column.Column)
			}
			hasReplicaIdentity = hasReplicaIdentity || column.IsReplicaIdentity || column.TableHasReplicaIdentityFull
			if selected {
				tableColumns = append(tableColumns, column.Column)
			}
		}
		if len(tableColumns) == 0 {
			return nil, tableError(NoSelectedColumns, "")
		}
		if cfg.CDC && !hasReplicaIdentity {
			return nil, tableError(NoReplicaIdentity, "")
		}
		selectedColumns = append(selectedColumns, tableColumns)
	}
	return selectedColumns, nil
}
