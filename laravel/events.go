package laravel

import (
	"context"
	"fmt"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"go.laravel.com/event"
)

// TransitionCommitted is emitted for every committed transition, including an
// explicit self-transition. Replaying a receipt emits no new event.
type TransitionCommitted struct{ Entry states.HistoryEntry }

// StateChanged is emitted only when the stored state code changes.
type StateChanged struct{ Entry states.HistoryEntry }

// Dispatch can be assigned to states.RuntimeOptions.Listener. The executor
// invokes it after the true commit and isolates listener failures. For durable
// delivery, configure a transactional outbox instead of relying on callbacks.
func Dispatch(ctx context.Context, e states.Event) error {
	switch e.Type {
	case states.TransitionCommitted:
		return event.Dispatch(ctx, TransitionCommitted{Entry: e.Entry})
	case states.StateChanged:
		return event.Dispatch(ctx, StateChanged{Entry: e.Entry})
	default:
		return fmt.Errorf("laravel states: unknown event %q", e.Type)
	}
}
