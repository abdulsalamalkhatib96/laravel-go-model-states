package states_test

import (
	"context"
	"errors"
	"testing"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

func TestInvalidGeneratedTransitionIDRollsBack(t *testing.T) {
	for _, id := range []string{"", string([]byte{0xff})} {
		s := seed(t)
		r := newRuntime(t, s, states.RuntimeOptions{
			History:     true,
			Idempotency: true,
			NewID:       func() (string, error) { return id, nil },
		})
		c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{
			Handler: func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
				return states.Changes{"note": "changed"}, nil
			},
		})
		_, err := states.Execute(context.Background(), r, c, request("invalid-id"))
		if !errors.Is(err, states.ErrInvalidRequest) {
			t.Fatalf("invalid ID accepted: %v", err)
		}
		record := read(t, s)
		if record.State != "pending" || record.Version != 0 || record.Data["note"] != "old" {
			t.Fatalf("partial writes: %+v", record)
		}
		history, err := r.History(context.Background(), subject, states.Actor{}, states.HistoryQuery{})
		if err != nil || len(history) != 0 {
			t.Fatalf("unexpected history: %v %v", history, err)
		}
	}
}
