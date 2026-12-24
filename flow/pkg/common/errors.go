package common

import (
	"errors"
	"fmt"
	"strings"
)

// gRPC ErrorInfo constants
const (
	ErrorInfoDomain = "peerdb.io"
	// MaxTablesInErrorDetails bounds table lists carried in gRPC status metadata.
	// Rich gRPC errors are transported in response headers/trailers, which have
	// substantially smaller limits than response bodies.
	MaxTablesInErrorDetails = 20

	ErrorInfoReasonMirror                 = "MIRROR"
	ErrorInfoReasonSourceTableMissing     = "SOURCE_TABLE_MISSING"
	ErrorInfoReasonTablesNotInPublication = "TABLES_NOT_IN_PUBLICATION"
	ErrorInfoReasonSourceValidationFailed = "SOURCE_VALIDATION_FAILED"
	ErrorInfoReasonSourceConnectionFailed = "SOURCE_CONNECTION_FAILED"
	ErrorInfoReasonUnderMaintenance       = "UNDER_MAINTENANCE"

	ErrorMetadataOffendingField = "offendingField"
	ErrorMetadataPublication    = "publication"
	ErrorMetadataTableCount     = "tableCount"
)

var ErrUnderMaintenance = errors.New("PeerDB is under maintenance. Please retry in a few minutes")

type SourceTablesMissingError struct {
	Tables []QualifiedTable
}

func NewSourceTablesMissingError(tables []QualifiedTable) *SourceTablesMissingError {
	return &SourceTablesMissingError{Tables: tables}
}

func (e *SourceTablesMissingError) Error() string {
	return "source tables do not exist: " + formatTablesForError(e.Tables)
}

type ChangeStreamsNotEnabledError struct {
	Tables []QualifiedTable
}

func (e *ChangeStreamsNotEnabledError) Error() string {
	return "change streams are not enabled for collections: " + formatTablesForError(e.Tables) +
		`; enable them with db.adminCommand({modifyChangeStreams: 1, database: "<db>", collection: "<collection>", enable: true})`
}

type TablesNotInPublicationError struct {
	Publication string
	Tables      []QualifiedTable
}

func NewTablesNotInPublicationError(publication string, tables []QualifiedTable) *TablesNotInPublicationError {
	return &TablesNotInPublicationError{Publication: publication, Tables: tables}
}

func (e *TablesNotInPublicationError) Error() string {
	return fmt.Sprintf("tables not in publication %q: %s", e.Publication, formatTablesForError(e.Tables))
}

type ChildTablesNotReadableError struct {
	Tables []QualifiedTable
}

func NewChildTablesNotReadableError(tables []QualifiedTable) *ChildTablesNotReadableError {
	return &ChildTablesNotReadableError{Tables: tables}
}

func (e *ChildTablesNotReadableError) Error() string {
	return fmt.Sprintf("missing permissions on %d child tables (%s). The initial load reads them directly and they "+
		"don't inherit the parent's grants, please grant SELECT on each and USAGE on their schemas",
		len(e.Tables), formatTablesForError(e.Tables))
}

func formatTablesForError(tables []QualifiedTable) string {
	limit := min(len(tables), MaxTablesInErrorDetails)
	parts := make([]string, limit)
	for i, t := range tables[:limit] {
		parts[i] = fmt.Sprintf("%s.%s", t.Namespace, t.Table)
	}
	if omitted := len(tables) - limit; omitted > 0 {
		parts = append(parts, fmt.Sprintf("and %d more", omitted))
	}
	return strings.Join(parts, ", ")
}

type ReplicaIdentifierInUseError struct {
	Id string
}

func NewReplicaIdentifierInUseError(id string) *ReplicaIdentifierInUseError {
	return &ReplicaIdentifierInUseError{Id: id}
}

func (e *ReplicaIdentifierInUseError) Error() string {
	return fmt.Sprintf("replica identifier %q is already in use by a replica registered on the source database", e.Id)
}
