package cmd

import (
	"fmt"
	"log/slog"
	"strconv"

	"github.com/gogo/googleapis/google/rpc"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"

	"github.com/PeerDB-io/peerdb/flow/generated/grpc_handler"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// APIError is a strongly-typed error that must be a gRPC status error.
// All handler methods should return this type instead of the generic error interface.
type APIError = grpc_handler.APIError

type apiError struct {
	status *status.Status
}

func newAPIError(s *status.Status) *apiError {
	return &apiError{status: s}
}

func NewInvalidArgumentApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.InvalidArgument, err, details...))
}

func NewFailedPreconditionApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.FailedPrecondition, err, details...))
}

func NewInternalApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.Internal, err, details...))
}

func NewUnavailableApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.Unavailable, err, details...))
}

func NewUnimplementedApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.Unimplemented, err, details...))
}

func NewAlreadyExistsApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.AlreadyExists, err, details...))
}

func NewNotFoundApiError(err error, details ...protoadapt.MessageV1) *apiError {
	return newAPIError(convertToStatus(codes.NotFound, err, details...))
}

// NewUnderMaintenanceApiError is the Unavailable error for requests denied while maintenance mode is on.
func NewUnderMaintenanceApiError() *apiError {
	return NewUnavailableApiError(common.ErrUnderMaintenance, NewUnderMaintenanceErrorInfo())
}

func (e *apiError) Error() string {
	if e.status == nil {
		return "unknown error"
	}
	return e.status.Err().Error()
}

func (e *apiError) GRPCStatus() *status.Status {
	return e.status
}

func (e *apiError) Code() codes.Code {
	if e.status == nil {
		return codes.Unknown
	}
	return e.status.Code()
}

func convertToStatus(code codes.Code, err error, details ...protoadapt.MessageV1) *status.Status {
	errorStatus := status.New(code, err.Error())
	if len(details) == 0 {
		return errorStatus
	}
	richStatus, err := errorStatus.WithDetails(details...)
	if err != nil {
		// This cannot happen because we control all calls to convertToStatus and only pass code != OK and valid proto details
		slog.Error("Failed to convert to grpc proto error", slog.Any("error", err)) //nolint:sloglint // No context in conversion helper
		return errorStatus
	}

	return richStatus
}

func NewMirrorErrorInfo(metadata map[string]string) *rpc.ErrorInfo {
	return &rpc.ErrorInfo{
		Reason:   common.ErrorInfoReasonMirror,
		Domain:   common.ErrorInfoDomain,
		Metadata: metadata,
	}
}

func NewSourceTableMissingErrorInfo(tableCount int) *rpc.ErrorInfo {
	return &rpc.ErrorInfo{
		Reason:   common.ErrorInfoReasonSourceTableMissing,
		Domain:   common.ErrorInfoDomain,
		Metadata: map[string]string{common.ErrorMetadataTableCount: strconv.Itoa(tableCount)},
	}
}

func NewSourceValidationFailedErrorInfo() *rpc.ErrorInfo {
	return &rpc.ErrorInfo{
		Reason: common.ErrorInfoReasonSourceValidationFailed,
		Domain: common.ErrorInfoDomain,
	}
}

func NewUnderMaintenanceErrorInfo() *rpc.ErrorInfo {
	return &rpc.ErrorInfo{
		Reason: common.ErrorInfoReasonUnderMaintenance,
		Domain: common.ErrorInfoDomain,
	}
}

func NewSourceConnectionFailedErrorInfo() *rpc.ErrorInfo {
	return &rpc.ErrorInfo{
		Reason: common.ErrorInfoReasonSourceConnectionFailed,
		Domain: common.ErrorInfoDomain,
	}
}

// NewSourceTableMissingPreconditionFailure builds the per-table breakdown detail
// that accompanies the SOURCE_TABLE_MISSING ErrorInfo on FailedPrecondition.
func NewSourceTableMissingPreconditionFailure(tables []common.QualifiedTable) protoadapt.MessageV1 {
	violations := make([]*errdetails.PreconditionFailure_Violation, len(tables))
	for i, t := range tables {
		subject := fmt.Sprintf("%s.%s", t.Namespace, t.Table)
		violations[i] = &errdetails.PreconditionFailure_Violation{
			Type:        common.ErrorInfoReasonSourceTableMissing,
			Subject:     subject,
			Description: fmt.Sprintf("source table %s does not exist", subject),
		}
	}
	return protoadapt.MessageV1Of(&errdetails.PreconditionFailure{Violations: violations})
}

func NewSourceTableMissingErrorDetails(tables []common.QualifiedTable) []protoadapt.MessageV1 {
	displayedTables := tables[:min(len(tables), common.MaxTablesInErrorDetails)]
	return []protoadapt.MessageV1{
		NewSourceTableMissingErrorInfo(len(tables)),
		NewSourceTableMissingPreconditionFailure(displayedTables),
	}
}

func NewTablesNotInPublicationErrorInfo(publication string, tableCount int) *rpc.ErrorInfo {
	return &rpc.ErrorInfo{
		Reason: common.ErrorInfoReasonTablesNotInPublication,
		Domain: common.ErrorInfoDomain,
		Metadata: map[string]string{
			common.ErrorMetadataPublication: publication,
			common.ErrorMetadataTableCount:  strconv.Itoa(tableCount),
		},
	}
}

// NewTablesNotInPublicationPreconditionFailure builds the per-table breakdown detail
// that accompanies the TABLES_NOT_IN_PUBLICATION ErrorInfo on FailedPrecondition.
func NewTablesNotInPublicationPreconditionFailure(publication string, tables []common.QualifiedTable) protoadapt.MessageV1 {
	violations := make([]*errdetails.PreconditionFailure_Violation, len(tables))
	for i, t := range tables {
		subject := fmt.Sprintf("%s.%s", t.Namespace, t.Table)
		violations[i] = &errdetails.PreconditionFailure_Violation{
			Type:        common.ErrorInfoReasonTablesNotInPublication,
			Subject:     subject,
			Description: fmt.Sprintf("table %s is not in publication %q", subject, publication),
		}
	}
	return protoadapt.MessageV1Of(&errdetails.PreconditionFailure{Violations: violations})
}

func NewTablesNotInPublicationErrorDetails(
	publication string,
	tables []common.QualifiedTable,
) []protoadapt.MessageV1 {
	displayedTables := tables[:min(len(tables), common.MaxTablesInErrorDetails)]
	return []protoadapt.MessageV1{
		NewTablesNotInPublicationErrorInfo(publication, len(tables)),
		NewTablesNotInPublicationPreconditionFailure(publication, displayedTables),
	}
}
