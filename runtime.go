package states

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"time"
	"unicode/utf8"
)

// Runtime is immutable after construction and safe to share. User callbacks
// must themselves be safe for concurrent calls on independent records.
type Runtime[S ~string, A ~string] struct {
	machine      *Machine[S, A]
	store        Store
	binding      Binding
	options      RuntimeOptions
	metadataKeys map[string]bool
}

func NewRuntime[S ~string, A ~string](machine *Machine[S, A], store Store, binding Binding, options RuntimeOptions) (*Runtime[S, A], error) {
	if machine == nil || !machine.compiled() || isNilInterface(store) {
		return nil, fmt.Errorf("%w: machine and store are required", ErrInvalidDefinition)
	}
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	if options.MaxMetadataBytes < 0 {
		return nil, fmt.Errorf("%w: negative metadata limit", ErrInvalidDefinition)
	}
	if options.MaxMetadataBytes == 0 {
		options.MaxMetadataBytes = 4096
	}
	if options.Clock == nil {
		options.Clock = time.Now
	}
	if options.NewID == nil {
		options.NewID = randomID
	}
	keys := make(map[string]bool, len(options.MetadataKeys))
	for _, key := range options.MetadataKeys {
		keys[key] = true
	}
	options.MetadataKeys = append([]string(nil), options.MetadataKeys...)
	return &Runtime[S, A]{machine: machine, store: store, binding: binding.Clone(), options: options, metadataKeys: keys}, nil
}

func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func randomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (r *Runtime[S, A]) Name() string            { return r.machine.Name() }
func (r *Runtime[S, A]) Revision() int           { return r.machine.Revision() }
func (r *Runtime[S, A]) Binding() Binding        { return r.binding.Clone() }
func (r *Runtime[S, A]) Machine() *Machine[S, A] { return r.machine }
func (r *Runtime[S, A]) ExportMermaid() string   { return r.machine.ExportMermaid() }
func (r *Runtime[S, A]) StateNames() []string {
	values := r.machine.States()
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}
func (r *Runtime[S, A]) ActionNames() []string {
	values := r.machine.Actions()
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}

// Command binds a compile-time input type to one action in one machine. Its
// handlers cannot be supplied by a request or swapped after construction.
type Command[S ~string, A ~string, I any] struct {
	machine *Machine[S, A]
	action  A
	options CommandOptions[S, A, I]
}

func NewCommand[S ~string, A ~string, I any](machine *Machine[S, A], action A, options CommandOptions[S, A, I]) (Command[S, A, I], error) {
	if machine == nil {
		return Command[S, A, I]{}, fmt.Errorf("%w: nil command machine", ErrInvalidDefinition)
	}
	if !machine.HasAction(action) {
		return Command[S, A, I]{}, fmt.Errorf("%w: %q", ErrUnknownAction, action)
	}
	for _, g := range options.Guards {
		if g == nil {
			return Command[S, A, I]{}, fmt.Errorf("%w: nil guard", ErrInvalidDefinition)
		}
	}
	options.Guards = append([]Guard[S, A, I](nil), options.Guards...)
	if options.CloneInput == nil {
		options.CloneInput = jsonClone[I]
	}
	if options.Fingerprint == nil {
		options.Fingerprint = func(input I) ([]byte, error) { return json.Marshal(input) }
	}
	return Command[S, A, I]{machine: machine, action: action, options: options}, nil
}

func (c Command[S, A, I]) Action() A { return c.action }

func jsonClone[I any](input I) (I, error) {
	var out I
	if err := validateJSONStrings(reflect.ValueOf(input), map[visit]bool{}); err != nil {
		return out, err
	}
	b, err := json.Marshal(input)
	if err != nil {
		return out, err
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.UseNumber()
	err = decoder.Decode(&out)
	return out, err
}

// encoding/json replaces malformed string bytes. Reject those before cloning
// so two distinct invalid inputs cannot collapse to the same fingerprint.
func validateJSONStrings(v reflect.Value, seen map[visit]bool) error {
	if !v.IsValid() {
		return nil
	}
	switch v.Kind() {
	case reflect.String:
		if !utf8.ValidString(v.String()) {
			return fmt.Errorf("input contains invalid UTF-8")
		}
	case reflect.Interface:
		if !v.IsNil() {
			return validateJSONStrings(v.Elem(), seen)
		}
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		key := visit{typ: v.Type(), ptr: v.Pointer()}
		if seen[key] {
			return nil
		}
		seen[key] = true
		return validateJSONStrings(v.Elem(), seen)
	case reflect.Map:
		if v.IsNil() {
			return nil
		}
		key := visit{typ: v.Type(), ptr: uintptr(v.UnsafePointer())}
		if seen[key] {
			return nil
		}
		seen[key] = true
		it := v.MapRange()
		for it.Next() {
			if err := validateJSONStrings(it.Key(), seen); err != nil {
				return err
			}
			if err := validateJSONStrings(it.Value(), seen); err != nil {
				return err
			}
		}
	case reflect.Slice:
		if v.IsNil() {
			return nil
		}
		key := visit{typ: v.Type(), ptr: v.Pointer(), len: v.Len()}
		if seen[key] {
			return nil
		}
		seen[key] = true
		for i := 0; i < v.Len(); i++ {
			if err := validateJSONStrings(v.Index(i), seen); err != nil {
				return err
			}
		}
	case reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if err := validateJSONStrings(v.Index(i), seen); err != nil {
				return err
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			if field.IsExported() && field.Tag.Get("json") != "-" {
				if err := validateJSONStrings(v.Field(i), seen); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (r *Runtime[S, A]) authorize(ctx context.Context, tx Tx, operation string, subject Subject, actor Actor, action string, record Record) error {
	if r.options.Authorize == nil {
		return nil
	}
	return r.options.Authorize(ctx, tx, Access{Operation: operation, Machine: r.Name(), Binding: r.Binding(), Subject: subject, Actor: actor, Action: action, Record: record.Clone()})
}

func (r *Runtime[S, A]) metadata(values map[string]string) (map[string]string, error) {
	filtered := map[string]string{}
	for key, value := range values {
		if r.metadataKeys[key] {
			if !utf8.ValidString(key) || !utf8.ValidString(value) {
				return nil, fmt.Errorf("%w: metadata must be valid UTF-8", ErrInvalidRequest)
			}
			filtered[key] = value
		}
	}
	b, err := json.Marshal(filtered)
	if err != nil {
		return nil, err
	}
	if len(b) > r.options.MaxMetadataBytes {
		return nil, fmt.Errorf("%w: metadata exceeds %d bytes", ErrInvalidRequest, r.options.MaxMetadataBytes)
	}
	return filtered, nil
}

// History authorizes against the current scoped subject before reading audit
// data. It never exposes deleted subjects or other tenants through history.
func (r *Runtime[S, A]) History(ctx context.Context, subject Subject, actor Actor, q HistoryQuery) ([]HistoryEntry, error) {
	if !r.options.History {
		return nil, fmt.Errorf("%w: history disabled", ErrUnsupportedCapability)
	}
	if err := r.binding.ValidateSubject(subject); err != nil {
		return nil, err
	}
	if q.Limit == 0 {
		q.Limit = 50
	}
	if q.Limit < 1 || q.Limit > 100 || q.BeforeVersion < 0 {
		return nil, fmt.Errorf("%w: invalid history page", ErrInvalidRequest)
	}
	tx, err := r.store.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	record, err := tx.Load(tx.Context(), r.binding, subject, false)
	if err != nil {
		return nil, err
	}
	if err = r.authorize(tx.Context(), tx, "history", subject, actor, "", record); err != nil {
		return nil, err
	}
	return tx.History(tx.Context(), r.binding, subject, q)
}

// GetReceipt retrieves a committed outcome by key after applying the same
// current authorization and tenant rules used for an execution replay.
func (r *Runtime[S, A]) GetReceipt(ctx context.Context, subject Subject, actor Actor, key string) (Result, error) {
	if !r.options.Idempotency {
		return Result{}, fmt.Errorf("%w: idempotency disabled", ErrUnsupportedCapability)
	}
	if err := r.binding.ValidateSubject(subject); err != nil {
		return Result{}, err
	}
	if key == "" || len(key) > 200 {
		return Result{}, fmt.Errorf("%w: invalid receipt key", ErrInvalidRequest)
	}
	tx, err := r.store.Begin(ctx)
	if err != nil {
		return Result{}, err
	}
	defer tx.Rollback(ctx)
	record, err := tx.Load(tx.Context(), r.binding, subject, false)
	if err != nil {
		return Result{}, err
	}
	if err = r.authorize(tx.Context(), tx, "receipt", subject, actor, "", record); err != nil {
		return Result{}, err
	}
	receipt, found, err := tx.FindReceipt(tx.Context(), r.binding, subject, key)
	if err != nil {
		return Result{}, err
	}
	if !found {
		return Result{}, ErrNotFound
	}
	if err = r.authorize(tx.Context(), tx, "replay", subject, actor, receipt.Result.Action, record); err != nil {
		return Result{}, err
	}
	result := receipt.Result
	result.Status = Committed
	result.Replayed = true
	return result, nil
}
