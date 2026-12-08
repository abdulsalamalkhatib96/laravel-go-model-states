package states

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"unicode/utf8"
)

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

// ValidIdentifier accepts portable, unqualified SQL identifiers. Table/schema
// selection belongs to startup configuration, never to an HTTP payload.
func ValidIdentifier(s string) bool { return identifier.MatchString(s) }

func (b Binding) Validate() error {
	if b.SubjectType == "" || len(b.SubjectType) > 128 || !utf8.ValidString(b.SubjectType) {
		return fmt.Errorf("%w: invalid subject type", ErrInvalidBinding)
	}
	for _, v := range []string{b.Table, b.IDColumn, b.StateColumn, b.VersionColumn} {
		if !ValidIdentifier(v) {
			return fmt.Errorf("%w: invalid identifier %q", ErrInvalidBinding, v)
		}
	}
	for _, v := range []string{b.TenantColumn, b.DeletedAtColumn} {
		if v != "" && !ValidIdentifier(v) {
			return fmt.Errorf("%w: invalid identifier %q", ErrInvalidBinding, v)
		}
	}
	seen := map[string]bool{}
	for _, v := range []string{b.IDColumn, b.StateColumn, b.VersionColumn, b.TenantColumn, b.DeletedAtColumn} {
		if v == "" {
			continue
		}
		key := strings.ToLower(v)
		if seen[key] {
			return fmt.Errorf("%w: duplicate column %q", ErrInvalidBinding, v)
		}
		seen[key] = true
	}
	for _, v := range b.DataColumns {
		key := strings.ToLower(v)
		if !ValidIdentifier(v) || seen[key] {
			return fmt.Errorf("%w: invalid or protected data column %q", ErrInvalidBinding, v)
		}
		seen[key] = true
	}
	return nil
}

func (b Binding) Clone() Binding { b.DataColumns = append([]string(nil), b.DataColumns...); return b }

// Identity namespaces audit data by the immutable physical model binding.
// Renaming these columns requires migrating retained audit namespaces too.
func (b Binding) Identity() string {
	data, _ := json.Marshal([]string{b.SubjectType, b.Table, b.IDColumn, b.TenantColumn, b.StateColumn, b.VersionColumn})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (b Binding) ValidateSubject(s Subject) error {
	if s.ID == "" || len(s.ID) > 200 || !utf8.ValidString(s.ID) || len(s.TenantID) > 200 || !utf8.ValidString(s.TenantID) {
		return fmt.Errorf("%w: invalid subject identity", ErrInvalidRequest)
	}
	if (b.TenantColumn != "" && s.TenantID == "") || (b.TenantColumn == "" && s.TenantID != "") {
		return fmt.Errorf("%w: tenant scope does not match binding", ErrInvalidRequest)
	}
	return nil
}

func (b Binding) ValidateChanges(changes Changes) error {
	allowed := map[string]bool{}
	for _, v := range b.DataColumns {
		allowed[v] = true
	}
	for key := range changes {
		if !allowed[key] {
			return fmt.Errorf("%w: patch column %q is not allowed", ErrInvalidRequest, key)
		}
	}
	return nil
}

// Clone returns an isolated working snapshot, including maps, slices, pointers
// and []byte values. Adapters should expose database values, not active resources
// such as channels, open files or closures, as record data.
func (r Record) Clone() Record {
	if r.Data != nil {
		r.Data = cloneReflect(reflect.ValueOf(r.Data), map[visit]reflect.Value{}).Interface().(map[string]any)
	}
	return r
}

type visit struct {
	typ reflect.Type
	ptr uintptr
	len int
}

func cloneReflect(v reflect.Value, seen map[visit]reflect.Value) reflect.Value {
	if !v.IsValid() {
		return v
	}
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(cloneReflect(v.Elem(), seen))
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		key := visit{typ: v.Type(), ptr: v.Pointer()}
		if prior, ok := seen[key]; ok {
			return prior
		}
		out := reflect.New(v.Type().Elem())
		seen[key] = out
		out.Elem().Set(cloneReflect(v.Elem(), seen))
		return out
	case reflect.Map:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		key := visit{typ: v.Type(), ptr: uintptr(v.UnsafePointer())}
		if prior, ok := seen[key]; ok {
			return prior
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		seen[key] = out
		it := v.MapRange()
		for it.Next() {
			out.SetMapIndex(it.Key(), cloneReflect(it.Value(), seen))
		}
		return out
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		key := visit{typ: v.Type(), ptr: v.Pointer(), len: v.Len()}
		if prior, ok := seen[key]; ok {
			return prior
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		seen[key] = out
		for i := 0; i < v.Len(); i++ {
			out.Index(i).Set(cloneReflect(v.Index(i), seen))
		}
		return out
	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := 0; i < v.Len(); i++ {
			out.Index(i).Set(cloneReflect(v.Index(i), seen))
		}
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				out.Field(i).Set(cloneReflect(v.Field(i), seen))
			}
		}
		return out
	default:
		return v
	}
}

func cloneStrings(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
func cloneEntry(e HistoryEntry) HistoryEntry { e.Metadata = cloneStrings(e.Metadata); return e }
func cloneEvent(e Event) Event               { e.Entry = cloneEntry(e.Entry); return e }
