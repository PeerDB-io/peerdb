package exceptions

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"
)

type CatalogError struct {
	error
}

func NewCatalogError(err error) *CatalogError {
	return &CatalogError{err}
}

func (e *CatalogError) Unwrap() error {
	return e.error
}

type PostgresWalError struct {
	error
	Msg *pgproto3.ErrorResponse
}

func NewPostgresWalError(err error, msg *pgproto3.ErrorResponse) *PostgresWalError {
	return &PostgresWalError{err, msg}
}

func (e *PostgresWalError) Unwrap() error {
	return e.error
}

func (e *PostgresWalError) Error() string {
	return fmt.Sprintf("Postgres WAL error: %s, message: %+v", e.error.Error(), e.Msg)
}

func (e *PostgresWalError) UnderlyingError() *pgproto3.ErrorResponse {
	return e.Msg
}

type TablesNotInPublicationError struct {
	publicationName string
	tables          []string
}

func NewTablesNotInPublicationError(tables []string, publicationName string) *TablesNotInPublicationError {
	return &TablesNotInPublicationError{publicationName, tables}
}

func (e *TablesNotInPublicationError) Error() string {
	return fmt.Sprintf("some additional tables not present in user-provided publication %s: %s",
		e.publicationName,
		strings.Join(e.tables, ","))
}

type PostgresLogicalMessageProcessingError struct {
	error
}

func NewPostgresLogicalMessageProcessingError(err error) *PostgresLogicalMessageProcessingError {
	return &PostgresLogicalMessageProcessingError{err}
}

func (e *PostgresLogicalMessageProcessingError) Error() string {
	return "Logical message processing error: " + e.error.Error()
}

func (e *PostgresLogicalMessageProcessingError) Unwrap() error {
	return e.error
}

// DDLReplicationError is raised when replicated DDL needs an operator: it could not be
// captured or applied (Blocking: the mirror stops normalizing until it is resolved), or it was
// applied but left something the destination cannot reproduce, such as values recomputed by a
// table rewrite.
type DDLReplicationError struct {
	Err      error
	Object   string
	Message  string
	Blocking bool
}

func NewDDLReplicationError(object string, message string, err error, blocking bool) *DDLReplicationError {
	return &DDLReplicationError{Object: object, Message: message, Err: err, Blocking: blocking}
}

func (e *DDLReplicationError) Error() string {
	msg := "DDL replication: " + e.Message
	if e.Object != "" {
		msg = "DDL replication of " + e.Object + ": " + e.Message
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *DDLReplicationError) Unwrap() error {
	return e.Err
}

type PublicationMissingError struct {
	PublicationName string
}

func NewPublicationMissingError(publicationName string) *PublicationMissingError {
	return &PublicationMissingError{PublicationName: publicationName}
}

func (e *PublicationMissingError) Error() string {
	return fmt.Sprintf("publication %s does not exist", e.PublicationName)
}

type SlotMissingError struct {
	SlotName string
}

func NewSlotMissingError(slotName string) *SlotMissingError {
	return &SlotMissingError{SlotName: slotName}
}

func (e *SlotMissingError) Error() string {
	return fmt.Sprintf("replication slot %s does not exist", e.SlotName)
}

type ReplStateDesyncError struct {
	Message string
}

func NewReplStateDesyncError(message string) *ReplStateDesyncError {
	return &ReplStateDesyncError{Message: message}
}

func (e *ReplStateDesyncError) Error() string {
	return e.Message
}
