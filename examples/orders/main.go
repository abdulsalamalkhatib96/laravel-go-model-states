// Run from the repository root: go run ./examples/orders
package main

import (
	"context"
	"fmt"
	"log"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/memory"
)

type State string
type Action string

const (
	Draft     State  = "draft"
	Confirmed State  = "confirmed"
	Shipped   State  = "shipped"
	Confirm   Action = "confirm"
	Ship      Action = "ship"
)

type ConfirmInput struct{ Reference string }

func run() error {
	ctx := context.Background()
	machine, err := states.Compile(states.Definition[State, Action]{Name: "order.state", Revision: 1, Initial: Draft, States: []State{Draft, Confirmed, Shipped}, Terminal: []State{Shipped}, Transitions: []states.Edge[State, Action]{{From: Draft, Action: Confirm, To: Confirmed}, {From: Confirmed, Action: Ship, To: Shipped}}})
	if err != nil {
		return err
	}
	binding := states.Binding{SubjectType: "order", Table: "orders", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DataColumns: []string{"reference"}}
	subject := states.Subject{ID: "order-42", TenantID: "shop-1"}
	store := memory.New() // Example only: use sqlstore or laravel.NewStore for durability.
	if err = store.Put(binding, subject, states.Record{State: string(machine.Initial()), Version: 0}); err != nil {
		return err
	}
	runtime, err := states.NewRuntime(machine, store, binding, states.RuntimeOptions{History: true, Idempotency: true})
	if err != nil {
		return err
	}
	confirm, err := states.NewCommand(machine, Confirm, states.CommandOptions[State, Action, ConfirmInput]{Handler: func(_ context.Context, w states.Work[State, Action, ConfirmInput]) (states.Changes, error) {
		return states.Changes{"reference": w.Input.Reference}, nil
	}})
	if err != nil {
		return err
	}
	request := states.Request[ConfirmInput]{Subject: subject, ExpectedVersion: 0, IdempotencyKey: "checkout-42", Actor: states.Actor{Type: "user", ID: "customer-1"}, Input: ConfirmInput{Reference: "PO-42"}}
	result, err := states.Execute(ctx, runtime, confirm, request)
	if err != nil {
		return err
	}
	fmt.Printf("%s -> %s; version %d; %s\n", result.From, result.To, result.NewVersion, result.Status)
	replay, err := states.Execute(ctx, runtime, confirm, request)
	if err != nil {
		return err
	}
	fmt.Printf("same receipt: %t; replayed: %t\n", replay.TransitionID == result.TransitionID, replay.Replayed)
	history, err := runtime.History(ctx, subject, request.Actor, states.HistoryQuery{Limit: 10})
	if err != nil {
		return err
	}
	fmt.Printf("history entries: %d\n", len(history))
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
