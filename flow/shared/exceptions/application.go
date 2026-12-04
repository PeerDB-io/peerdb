package exceptions

type ApplicationErrorType string

var IrrecoverableApplicationErrorTypesMap = make(map[string]struct{})

var IrrecoverableApplicationErrorTypesList = make([]string, 0)

func NewIrrecoverableApplicationErrorType(errorType string) ApplicationErrorType {
	IrrecoverableApplicationErrorTypesMap[errorType] = struct{}{}
	IrrecoverableApplicationErrorTypesList = append(IrrecoverableApplicationErrorTypesList, errorType)
	return ApplicationErrorType(errorType)
}

var (
	ApplicationErrorTypeIrrecoverableInvalidSnapshot        = NewIrrecoverableApplicationErrorType("irrecoverable_invalid_snapshot")
	ApplicationErrorTypeIrrecoverableCouldNotImportSnapshot = NewIrrecoverableApplicationErrorType("irrecoverable_could_not_import_snapshot")
	ApplicationErrorTypeIrrecoverableExistingSlot           = NewIrrecoverableApplicationErrorType("irrecoverable_existing_slot")
	ApplicationErrorTypeIrrecoverableMissingTables          = NewIrrecoverableApplicationErrorType("irrecoverable_missing_tables")
	// The pg_dump schema migration found source extensions that the destination cannot install.
	ApplicationErrorTypeIrrecoverableExtensionNotAvailable = NewIrrecoverableApplicationErrorType(
		"irrecoverable_extension_not_available")
	// The pg_dump schema migration's destination user may not create a source extension.
	ApplicationErrorTypeIrrecoverableExtensionPermissionDenied = NewIrrecoverableApplicationErrorType(
		"irrecoverable_extension_permission_denied")
)

func (a ApplicationErrorType) String() string {
	return string(a)
}
