package states

import (
	"errors"
	"strings"
)

// Sentinel errors classify failures independently of their operational cause.
var (
	ErrInvalidDefinition     = errors.New("states: invalid definition")
	ErrUnknownState          = errors.New("states: unknown state")
	ErrUnknownAction         = errors.New("states: unknown action")
	ErrTransitionNotAllowed  = errors.New("states: transition not allowed")
	ErrAmbiguousTransition   = errors.New("states: ambiguous transition")
	ErrGuardRejected         = errors.New("states: guard rejected")
	ErrUnauthorized          = errors.New("states: unauthorized")
	ErrVersionConflict       = errors.New("states: version conflict")
	ErrIdempotencyConflict   = errors.New("states: idempotency conflict")
	ErrOutcomeUnknown        = errors.New("states: commit outcome unknown")
	ErrUnsupportedCapability = errors.New("states: unsupported capability")
	ErrNotFound              = errors.New("states: subject not found")
	ErrInvalidRequest        = errors.New("states: invalid request")
	ErrInvalidBinding        = errors.New("states: invalid binding")
	ErrTransactionClosed     = errors.New("states: transaction closed")
	ErrTransactionDoomed     = errors.New("states: transaction must roll back")
)

// Error carries a stable classification and optional application code while
// retaining an underlying operational error. It supports errors.Is and
// errors.As. Applications decide which codes and messages may be exposed.
type Error struct {
	Kind  error
	Op    string
	Code  string
	Cause error
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	var parts []string
	if e.Op != "" {
		parts = append(parts, e.Op)
	}
	if e.Kind != nil {
		parts = append(parts, e.Kind.Error())
	}
	if e.Code != "" {
		parts = append(parts, e.Code)
	}
	if e.Cause != nil {
		parts = append(parts, e.Cause.Error())
	}
	if len(parts) == 0 {
		return "states: error"
	}
	return strings.Join(parts, ": ")
}

// Is matches the stable category. errors.Is also follows Unwrap to the cause.
func (e *Error) Is(target error) bool { return e != nil && e.Kind != nil && errors.Is(e.Kind, target) }

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}
