package laravel

import (
	"fmt"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"go.laravel.com/db"
	"go.laravel.com/validation/rule"
)

// Model binds a compiled definition to fixed SQL columns. It creates native
// Laravel queries; it does not replace the model package or its query builder.
type Model[S ~string, A ~string] struct {
	machine *states.Machine[S, A]
	binding states.Binding
}

func BindModel[S ~string, A ~string](machine *states.Machine[S, A], binding states.Binding) (*Model[S, A], error) {
	if machine == nil || machine.Name() == "" {
		return nil, fmt.Errorf("%w: missing machine", states.ErrInvalidDefinition)
	}
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	return &Model[S, A]{machine: machine, binding: binding.Clone()}, nil
}

func (m *Model[S, A]) Binding() states.Binding { return m.binding.Clone() }

// InitializeNew is an explicit creation helper. Call it only for a new model,
// never while hydrating an existing database row. Non-empty values are checked.
func (m *Model[S, A]) InitializeNew(value *S) error {
	if value == nil {
		return fmt.Errorf("%w: nil state field", states.ErrInvalidRequest)
	}
	if *value == "" {
		*value = m.machine.Initial()
		return nil
	}
	parsed, err := m.machine.ParseState(string(*value))
	if err != nil {
		return err
	}
	*value = parsed
	return nil
}

// Query starts a tenant-scoped, soft-delete-aware native query. TenantID must
// come from authenticated application context, not request payload fields.
func (m *Model[S, A]) Query(tenantID string) (*db.Query, error) {
	if err := m.binding.ValidateSubject(states.Subject{ID: "query", TenantID: tenantID}); err != nil {
		return nil, err
	}
	q := db.Table(m.binding.Table)
	if m.binding.TenantColumn != "" {
		q = q.Where(m.binding.TenantColumn, "=", tenantID)
	}
	if m.binding.DeletedAtColumn != "" {
		q = q.WhereNull(m.binding.DeletedAtColumn)
	}
	return q, nil
}

// WhereStates validates state membership before adding the condition. Empty
// selections match no rows, as Laravel's native WhereIn does.
func (m *Model[S, A]) WhereStates(tenantID string, values ...S) (*db.Query, error) {
	q, err := m.Query(tenantID)
	if err != nil {
		return nil, err
	}
	parsed := make([]S, len(values))
	for i, value := range values {
		parsed[i], err = m.machine.ParseState(string(value))
		if err != nil {
			return nil, err
		}
	}
	return q.WhereIn(m.binding.StateColumn, parsed), nil
}

// StateRule validates canonical stored codes. It is membership validation only;
// Execute still checks permissions, guards, and the current version.
func StateRule[S ~string, A ~string](machine *states.Machine[S, A]) rule.Check {
	if machine == nil {
		return rule.In[string]()
	}
	return rule.In(machine.States()...)
}

func ActionRule[S ~string, A ~string](machine *states.Machine[S, A]) rule.Check {
	if machine == nil {
		return rule.In[string]()
	}
	return rule.In(machine.Actions()...)
}

// ActionFromRule validates only the graph edge, not current executability.
func ActionFromRule[S ~string, A ~string](machine *states.Machine[S, A], from S) rule.Check {
	if machine == nil {
		return rule.In[string]()
	}
	edges := machine.TransitionsFrom(from)
	values := make([]A, len(edges))
	for i, e := range edges {
		values[i] = e.Action
	}
	return rule.In(values...)
}
