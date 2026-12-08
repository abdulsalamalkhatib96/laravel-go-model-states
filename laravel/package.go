package laravel

import (
	"context"
	"fmt"
	"reflect"
	"sort"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
	framework "go.laravel.com"
	"go.laravel.com/db"
)

// DiagnosticRuntime is implemented by every states.Runtime. It exposes no
// untyped command executor; actions and inputs remain bound at compile time.
type DiagnosticRuntime interface {
	Name() string
	Revision() int
	Binding() states.Binding
	StateNames() []string
	ActionNames() []string
	ExportMermaid() string
	History(context.Context, states.Subject, states.Actor, states.HistoryQuery) ([]states.HistoryEntry, error)
}

// ActorResolver authenticates the operator from the command's trusted context.
// A missing resolver disables history access through the console. The runtime
// also applies its configured authorizer to the requested subject.
type ActorResolver func(context.Context) (states.Actor, error)

type Registration struct {
	Runtime DiagnosticRuntime
	Actor   ActorResolver
}

type Options struct {
	Machines []Registration
	Storage  sqlstore.Config
	// Migrations opts into creation of the history, receipt and outbox tables.
	Migrations      bool
	DisableCommands bool
}

// Package is immutable after construction and can be registered more than
// once, as Laravel does while collecting migrations before booting the app.
type Package struct {
	machines        map[string]Registration
	names           []string
	store           *Store
	migrations      bool
	disableCommands bool
}

func New(options Options) (*Package, error) {
	p := &Package{machines: make(map[string]Registration), store: NewStore(options.Storage), migrations: options.Migrations, disableCommands: options.DisableCommands}
	for _, registration := range options.Machines {
		r := registration.Runtime
		if r == nil || (reflect.ValueOf(r).Kind() == reflect.Pointer && reflect.ValueOf(r).IsNil()) {
			return nil, fmt.Errorf("%w: nil registered runtime", states.ErrInvalidDefinition)
		}
		if r.Name() == "" {
			return nil, fmt.Errorf("%w: empty registered name", states.ErrInvalidDefinition)
		}
		if err := r.Binding().Validate(); err != nil {
			return nil, err
		}
		if _, found := p.machines[r.Name()]; found {
			return nil, fmt.Errorf("%w: duplicate machine %q", states.ErrInvalidDefinition, r.Name())
		}
		p.machines[r.Name()] = registration
		p.names = append(p.names, r.Name())
	}
	sort.Strings(p.names)
	// Validate configured names without requiring a database context at boot.
	cfg := options.Storage
	if cfg.Dialect == "" {
		cfg.Dialect = sqlstore.SQLite
	}
	if _, err := sqlstore.NormalizeConfig(cfg); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *Package) Register(app *framework.Registrar) error {
	app.Services(p)
	if p.migrations {
		app.Migrations(p.Migrations()...)
	}
	if !p.disableCommands {
		app.Commands(p.Commands()...)
	}
	return nil
}

func From(ctx context.Context) *Package { return framework.ServicesOf[*Package](ctx) }

func (p *Package) Names() []string { return append([]string(nil), p.names...) }

func (p *Package) Lookup(name string) (DiagnosticRuntime, bool) {
	r, ok := p.machines[name]
	return r.Runtime, ok
}

// Migrations returns native Laravel migrations. Migrations are not run by
// Register; the application runs its normal migration command during deploy.
func (p *Package) Migrations() []db.Migration {
	return []db.Migration{{Name: "2026_12_08_000001_create_model_states_tables", Run: func(ctx context.Context) error {
		conn, err := connection(ctx)
		if err != nil {
			return err
		}
		cfg, err := p.store.configFor(conn)
		if err != nil {
			return err
		}
		return sqlstore.Migrate(ctx, conn, cfg)
	}}}
}

var _ framework.Package = (*Package)(nil)
