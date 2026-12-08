package laravel

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"strings"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	framework "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/db"
)

func (p *Package) Commands() []framework.Command {
	commands := make([]framework.Command, 0, 5)
	for _, kind := range []string{"list", "inspect", "graph", "doctor", "history"} {
		commands = append(commands, &diagnosticCommand{pkg: p, kind: kind, limit: 50})
	}
	return commands
}

type diagnosticCommand struct {
	pkg    *Package
	kind   string
	tenant string
	before int64
	limit  int
}

func (c *diagnosticCommand) Name() string { return "states:" + c.kind }
func (c *diagnosticCommand) Description() string {
	switch c.kind {
	case "list":
		return "List registered model state machines"
	case "inspect":
		return "Inspect a machine's states, actions and binding"
	case "graph":
		return "Export a machine's Mermaid diagram"
	case "doctor":
		return "Check registered definitions and database columns"
	case "history":
		return "Read authorized, tenant-scoped transition history"
	default:
		return "Inspect model state machines"
	}
}

func (c *diagnosticCommand) Arguments() []framework.Argument {
	switch c.kind {
	case "inspect", "graph":
		return []framework.Argument{{Name: "MACHINE", Required: true}}
	case "history":
		return []framework.Argument{{Name: "MACHINE", Required: true}, {Name: "SUBJECT", Required: true}}
	case "doctor":
		return []framework.Argument{{Name: "MACHINE"}}
	default:
		return nil
	}
}

func (c *diagnosticCommand) Flags(flags *flag.FlagSet) {
	if c.kind != "history" {
		return
	}
	flags.StringVar(&c.tenant, "tenant", "", "Trusted tenant scope; runtime authorization still applies")
	flags.Int64Var(&c.before, "before", 0, "Exclusive upper version for keyset pagination")
	flags.IntVar(&c.limit, "limit", 50, "Maximum history entries (1..100)")
}

func (c *diagnosticCommand) Run(ctx context.Context, out *console.Console) error {
	if c.kind == "list" {
		rows := [][]string{}
		for _, name := range c.pkg.names {
			r := c.pkg.machines[name].Runtime
			b := r.Binding()
			rows = append(rows, []string{name, fmt.Sprint(r.Revision()), b.Table, b.StateColumn})
		}
		out.Table([]string{"Machine", "Revision", "Table", "State field"}, rows)
		return nil
	}
	if c.kind == "doctor" {
		names := c.pkg.names
		if len(out.Args) > 0 {
			names = []string{out.Args[0]}
		}
		for _, name := range names {
			r, ok := c.pkg.Lookup(name)
			if !ok {
				return console.Usagef("unknown machine %q", name)
			}
			if err := doctor(ctx, r); err != nil {
				return fmt.Errorf("machine %s: %w", name, err)
			}
			out.Line(name + ": definition and columns available")
		}
		if c.pkg.migrations {
			conn, err := connection(ctx)
			if err != nil {
				return err
			}
			cfg, err := c.pkg.store.configFor(conn)
			if err != nil {
				return err
			}
			for _, table := range []string{cfg.HistoryTable, cfg.ReceiptsTable, cfg.OutboxTable} {
				if _, err := db.Table(table).WhereRaw("1 = 0").Get[map[string]any](ctx); err != nil {
					return fmt.Errorf("table %s: %w", table, err)
				}
			}
			out.Line("History, receipt and outbox tables available")
		}
		return nil
	}
	if len(out.Args) == 0 {
		return console.Usagef("MACHINE is required")
	}
	registration, ok := c.pkg.machines[out.Args[0]]
	if !ok {
		return console.Usagef("unknown machine %q", out.Args[0])
	}
	r := registration.Runtime
	switch c.kind {
	case "graph":
		out.Line(r.ExportMermaid())
		return nil
	case "inspect":
		b := r.Binding()
		out.Table([]string{"Property", "Value"}, [][]string{{"Machine", r.Name()}, {"Revision", fmt.Sprint(r.Revision())}, {"States", strings.Join(r.StateNames(), ", ")}, {"Actions", strings.Join(r.ActionNames(), ", ")}, {"Table", b.Table}, {"State column", b.StateColumn}, {"Version column", b.VersionColumn}, {"Tenant column", b.TenantColumn}})
		return nil
	case "history":
		if len(out.Args) != 2 {
			return console.Usagef("MACHINE and SUBJECT are required")
		}
		if registration.Actor == nil {
			return fmt.Errorf("%w: no trusted console actor resolver configured", states.ErrUnauthorized)
		}
		actor, err := registration.Actor(ctx)
		if err != nil {
			return err
		}
		entries, err := r.History(ctx, states.Subject{ID: out.Args[1], TenantID: c.tenant}, actor, states.HistoryQuery{BeforeVersion: c.before, Limit: c.limit})
		if err != nil {
			return err
		}
		encoder := json.NewEncoder(out.Stdout())
		encoder.SetIndent("", "  ")
		return encoder.Encode(entries)
	default:
		return console.Usagef("unknown states command")
	}
}

func doctor(ctx context.Context, r DiagnosticRuntime) error {
	b := r.Binding()
	if err := b.Validate(); err != nil {
		return err
	}
	columns := []string{b.IDColumn, b.StateColumn, b.VersionColumn}
	if b.TenantColumn != "" {
		columns = append(columns, b.TenantColumn)
	}
	if b.DeletedAtColumn != "" {
		columns = append(columns, b.DeletedAtColumn)
	}
	columns = append(columns, b.DataColumns...)
	_, err := db.Table(b.Table).Select(columns...).WhereRaw("1 = 0").Get[map[string]any](ctx)
	return err
}
