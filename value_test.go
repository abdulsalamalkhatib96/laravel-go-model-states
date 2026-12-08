package states

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

var _ sql.Scanner = (*StateValue[testState, testAction])(nil)
var _ driver.Valuer = StateValue[testState, testAction]{}

func TestStateValueSQLJSONAndAlias(t *testing.T) {
	m := mustGraph(t)
	v, err := NewStateValue(m, testState("draft"))
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Scan([]byte("legacy_draft")); err != nil {
		t.Fatal(err)
	}
	if state, ok := v.Get(); !ok || state != "draft" {
		t.Fatalf("get: %q %t", state, ok)
	}
	db, err := v.Value()
	if err != nil || db != "draft" {
		t.Fatalf("value: %#v %v", db, err)
	}
	encoded, err := json.Marshal(v)
	if err != nil || string(encoded) != `"draft"` {
		t.Fatalf("json: %s %v", encoded, err)
	}
	if err := json.Unmarshal([]byte(`"paid"`), &v); err != nil {
		t.Fatal(err)
	}
	if state, _ := v.Get(); state != "paid" {
		t.Fatalf("state = %q", state)
	}
}

func TestStateValueRejectsInvalidStorage(t *testing.T) {
	m := mustGraph(t)
	for _, raw := range []any{"", "unknown", nil, 42, true, []byte("unknown")} {
		t.Run(fmt.Sprintf("%T_%v", raw, raw), func(t *testing.T) {
			v, err := NewStateValue(m, testState("draft"))
			if err != nil {
				t.Fatal(err)
			}
			if err := v.Scan(raw); !errors.Is(err, ErrUnknownState) {
				t.Fatalf("scan: %v", err)
			}
			if _, ok := v.Get(); ok {
				t.Fatal("failed scan retained a valid state")
			}
			if _, err := v.Value(); err == nil {
				t.Fatal("invalid state persisted")
			}
		})
	}
}

func TestStateValueNullablePolicy(t *testing.T) {
	m := mustGraph(t)
	v, err := NewNullableStateValue(m)
	if err != nil {
		t.Fatal(err)
	}
	if db, err := v.Value(); err != nil || db != nil {
		t.Fatalf("nullable: %#v %v", db, err)
	}
	if encoded, err := json.Marshal(v); err != nil || string(encoded) != "null" {
		t.Fatalf("null json: %s %v", encoded, err)
	}
	if err := v.Set("draft"); err != nil {
		t.Fatal(err)
	}
	if err := v.SetNull(); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte("null"), &v); err != nil {
		t.Fatal(err)
	}
	if err := v.Scan(nil); err != nil {
		t.Fatal(err)
	}
	if err := v.Scan(""); !errors.Is(err, ErrUnknownState) {
		t.Fatalf("nullable empty: %v", err)
	}
	if _, err := v.Value(); err == nil {
		t.Fatal("invalid nullable scan must not silently become NULL")
	}
	strict, _ := NewStateValue(m, testState("draft"))
	if err := strict.SetNull(); !errors.Is(err, ErrUnknownState) {
		t.Fatalf("strict null: %v", err)
	}
}

func TestStateValueZeroAndMalformedJSON(t *testing.T) {
	var zero StateValue[testState, testAction]
	if err := zero.Scan("draft"); !errors.Is(err, ErrInvalidDefinition) {
		t.Fatalf("zero scanner: %v", err)
	}
	if _, err := zero.Value(); !errors.Is(err, ErrInvalidDefinition) {
		t.Fatalf("zero value: %v", err)
	}
	for _, raw := range []string{`42`, `true`, `{}`, `[]`, `"unknown"`, `null`, `"draft" false`, `"draft`} {
		v, _ := NewStateValue(mustGraph(t), testState("draft"))
		if err := json.Unmarshal([]byte(raw), &v); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}

func TestErrorClassificationAndCause(t *testing.T) {
	cause := errors.New("database unavailable")
	err := &Error{Kind: ErrGuardRejected, Op: "guard", Code: "insufficient_funds", Cause: cause}
	if !errors.Is(err, ErrGuardRejected) || !errors.Is(err, cause) {
		t.Fatalf("classification lost: %v", err)
	}
	var detailed *Error
	if !errors.As(err, &detailed) || detailed.Code != "insufficient_funds" || errors.Unwrap(err) != cause {
		t.Fatalf("details lost: %v", err)
	}
	if err.Error() == "" {
		t.Fatal("empty error")
	}
}

func FuzzStateValueJSON(f *testing.F) {
	m, err := Compile(graphFixture())
	if err != nil {
		f.Fatal(err)
	}
	for _, raw := range []string{`"draft"`, `"legacy_draft"`, `null`, `"unknown"`, `{}`, `"paid"`} {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		v, err := NewNullableStateValue(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(raw), &v); err != nil {
			return
		}
		encoded, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		copy, _ := NewNullableStateValue(m)
		if err := json.Unmarshal(encoded, &copy); err != nil {
			t.Fatal(err)
		}
		a, av := v.Get()
		b, bv := copy.Get()
		if a != b || av != bv {
			t.Fatal("roundtrip changed state")
		}
	})
}
