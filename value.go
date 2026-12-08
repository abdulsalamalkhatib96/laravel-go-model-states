package states

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
)

// StateValue validates SQL and JSON serialization against an immutable machine.
// Its zero value is unbound and rejects all operations. Construct one explicitly
// before scanning. A failed scan invalidates the value instead of retaining an
// earlier state or silently producing NULL. This mutable wrapper is per model,
// while its Machine may be shared by all requests.
type StateValue[S ~string, A ~string] struct {
	machine  *Machine[S, A]
	state    S
	valid    bool
	nullable bool
	usable   bool
}

// NewStateValue creates a non-nullable validated value.
func NewStateValue[S ~string, A ~string](machine *Machine[S, A], state S) (StateValue[S, A], error) {
	v := StateValue[S, A]{machine: machine}
	err := v.Set(state)
	return v, err
}

// NewNullableStateValue creates an explicitly nullable value initially set NULL.
func NewNullableStateValue[S ~string, A ~string](machine *Machine[S, A]) (StateValue[S, A], error) {
	v := StateValue[S, A]{machine: machine, nullable: true}
	err := v.SetNull()
	return v, err
}

// Get returns the canonical state and whether a non-null state is present.
func (v StateValue[S, A]) Get() (S, bool) { return v.state, v.usable && v.valid }

func (v *StateValue[S, A]) clear() error {
	if v == nil {
		return &Error{Kind: ErrInvalidRequest, Op: "state_value", Code: "nil_receiver"}
	}
	var zero S
	v.state = zero
	v.valid = false
	v.usable = false
	if !v.machine.compiled() {
		return &Error{Kind: ErrInvalidDefinition, Op: "state_value", Code: "uncompiled_machine"}
	}
	return nil
}

// Set validates and canonicalizes a state. An error invalidates the value.
func (v *StateValue[S, A]) Set(state S) error {
	if err := v.clear(); err != nil {
		return err
	}
	canonical, err := v.machine.ParseState(string(state))
	if err != nil {
		return err
	}
	v.state = canonical
	v.valid = true
	v.usable = true
	return nil
}

// SetNull succeeds only when nullability was explicitly requested.
func (v *StateValue[S, A]) SetNull() error {
	if err := v.clear(); err != nil {
		return err
	}
	if !v.nullable {
		return &Error{Kind: ErrUnknownState, Op: "state_value", Code: "null_not_allowed"}
	}
	v.usable = true
	return nil
}

// Scan implements sql.Scanner without coercing numeric or boolean values.
func (v *StateValue[S, A]) Scan(src any) error {
	if err := v.clear(); err != nil {
		return err
	}
	switch value := src.(type) {
	case nil:
		return v.SetNull()
	case string:
		return v.Set(S(value))
	case []byte:
		return v.Set(S(string(value)))
	default:
		return &Error{Kind: ErrUnknownState, Op: "scan_state", Code: "invalid_type", Cause: fmt.Errorf("expected text, got %T", src)}
	}
}

// Value implements driver.Valuer using the canonical stable storage symbol.
func (v StateValue[S, A]) Value() (driver.Value, error) {
	if !v.machine.compiled() {
		return nil, &Error{Kind: ErrInvalidDefinition, Op: "state_value", Code: "uncompiled_machine"}
	}
	if !v.usable {
		return nil, &Error{Kind: ErrUnknownState, Op: "state_value", Code: "invalid_value"}
	}
	if !v.valid {
		if v.nullable {
			return nil, nil
		}
		return nil, &Error{Kind: ErrUnknownState, Op: "state_value", Code: "null_not_allowed"}
	}
	return string(v.state), nil
}

func (v StateValue[S, A]) MarshalJSON() ([]byte, error) {
	value, err := v.Value()
	if err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func (v *StateValue[S, A]) UnmarshalJSON(data []byte) error {
	if err := v.clear(); err != nil {
		return err
	}
	var raw *string
	if err := json.Unmarshal(data, &raw); err != nil {
		return &Error{Kind: ErrUnknownState, Op: "unmarshal_state", Code: "invalid_json", Cause: err}
	}
	if raw == nil {
		return v.SetNull()
	}
	return v.Set(S(*raw))
}
