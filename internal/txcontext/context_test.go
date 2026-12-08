package txcontext

import (
	"context"
	"errors"
	"testing"
	"time"
)

type key string

func TestMergePreservesTransactionAndCancelsOperation(t *testing.T) {
	base := context.WithValue(context.Background(), key("db"), "transaction")
	operation, cancel := context.WithCancel(context.WithValue(context.WithValue(context.Background(), key("db"), "pool"), key("trace"), "child"))
	ctx, cleanup := Merge(base, operation)
	defer cleanup()
	if ctx.Value(key("db")) != "transaction" || ctx.Value(key("trace")) != "child" {
		t.Fatal("values not merged safely")
	}
	cancel()
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("cancellation not immediately visible: %v", ctx.Err())
	}
	<-ctx.Done()
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("error=%v", ctx.Err())
	}
	if base.Err() != nil {
		t.Fatal("outer context canceled")
	}
}
func TestMergeHonorsBothDeadlinesAndBoundCancellation(t *testing.T) {
	bound, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	ctx, cleanup := Merge(bound, context.Background())
	defer cleanup()
	<-ctx.Done()
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("error=%v", ctx.Err())
	}
	base, stop := context.WithCancel(context.Background())
	merged, done := Merge(base, context.Background())
	defer done()
	stop()
	<-merged.Done()
	if !errors.Is(merged.Err(), context.Canceled) {
		t.Fatalf("error=%v", merged.Err())
	}
}
