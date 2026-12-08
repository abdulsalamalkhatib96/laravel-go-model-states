// Run from the repository root: go run ./examples/withdrawals
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/memory"
)

type State string
type Action string
type ApproveInput struct{ Reason string }

func run() error {
	ctx := context.Background()
	machine, err := states.Compile(states.Definition[State, Action]{Name: "withdrawal.state", Revision: 1, Initial: "pending", States: []State{"pending", "approved", "processing", "paid", "failed", "rejected"}, Terminal: []State{"paid", "rejected"}, Transitions: []states.Edge[State, Action]{{From: "pending", Action: "approve", To: "approved"}, {From: "pending", Action: "reject", To: "rejected"}, {From: "approved", Action: "submit", To: "processing"}, {From: "processing", Action: "confirm_paid", To: "paid"}, {From: "processing", Action: "confirm_failed", To: "failed"}, {From: "failed", Action: "retry", To: "processing"}}})
	if err != nil {
		return err
	}
	binding := states.Binding{SubjectType: "withdrawal", Table: "withdrawals", IDColumn: "id", TenantColumn: "brand_id", StateColumn: "state", VersionColumn: "version", DataColumns: []string{"verified", "approved_at", "reason"}}
	subject := states.Subject{ID: "withdrawal-12", TenantID: "brand-a"}
	actor := states.Actor{Type: "operator", ID: "reviewer-7"}
	store := memory.New()
	if err = store.Put(binding, subject, states.Record{State: "pending", Version: 12, Data: map[string]any{"verified": true}}); err != nil {
		return err
	}
	runtime, err := states.NewRuntime(machine, store, binding, states.RuntimeOptions{History: true, Idempotency: true, MetadataKeys: []string{"channel"}, Authorize: func(_ context.Context, _ states.Tx, a states.Access) error {
		// Substitute your application policy. Actor comes from authentication.
		if a.Actor != actor {
			return states.ErrUnauthorized
		}
		return nil
	}, Listener: func(_ context.Context, e states.Event) error {
		fmt.Printf("after commit: %s v%d\n", e.Type, e.Entry.Result.NewVersion)
		return nil
	}})
	if err != nil {
		return err
	}
	approve, err := states.NewCommand(machine, Action("approve"), states.CommandOptions[State, Action, ApproveInput]{Guards: []states.Guard[State, Action, ApproveInput]{func(_ context.Context, w states.Work[State, Action, ApproveInput]) (states.Decision, error) {
		verified, _ := w.Record.Data["verified"].(bool)
		if !verified {
			return states.Deny("verification_required"), nil
		}
		return states.Allow(), nil
	}}, Handler: func(_ context.Context, w states.Work[State, Action, ApproveInput]) (states.Changes, error) {
		return states.Changes{"approved_at": time.Now().UTC(), "reason": w.Input.Reason}, nil
	}})
	if err != nil {
		return err
	}
	result, err := states.Execute(ctx, runtime, approve, states.Request[ApproveInput]{Subject: subject, ExpectedVersion: 12, IdempotencyKey: "approval-12", Actor: actor, Input: ApproveInput{Reason: "Documents checked"}, Reason: "Manual review", Metadata: map[string]string{"channel": "backoffice"}})
	if err != nil {
		return err
	}
	fmt.Printf("saved %s -> %s, version %d\n", result.From, result.To, result.NewVersion)
	// Approval does not call a provider. The next submit command should append
	// durable outbox work; only a trusted provider confirmation reaches paid.
	fmt.Println(machine.ExportMermaid())
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
