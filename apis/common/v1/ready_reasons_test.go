package v1

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"sort"
	"testing"

	"github.com/krateo-platformops/plumbing/conditions"
)

const readyReasonsPath = "../../../docs/ready-reasons.json"

type readyReasonRow struct {
	Reason   string  `json:"reason"`
	Type     string  `json:"type"`
	Status   string  `json:"status"`
	Writer   string  `json:"writer"`
	ClearsBy *string `json:"clearsBy"`
}

// conditionConstructors lists every exported function of condition.go that
// returns a Condition, called with dummy arguments. Add a new constructor
// here; TestConditionConstructorTableIsComplete fails until you do.
var conditionConstructors = map[string]func() Condition{
	"Available":                    func() Condition { return Available() },
	"CreateWithheldByPolicy":       func() Condition { return CreateWithheldByPolicy("m") },
	"Creating":                     func() Condition { return Creating() },
	"Deleting":                     func() Condition { return Deleting() },
	"DeletionPolicyInvalid":        func() Condition { return DeletionPolicyInvalid("m") },
	"ManagementPolicyInvalid":      func() Condition { return ManagementPolicyInvalid("m") },
	"NotObserved":                  func() Condition { return NotObserved() },
	"ReconcileDeferred":            func() Condition { return ReconcileDeferred("m") },
	"ReconcileError":               func() Condition { return ReconcileError(errors.New("x")) },
	"ReconcilePaused":              func() Condition { return ReconcilePaused() },
	"ReadyDeletionPolicyInvalid":   func() Condition { return ReadyDeletionPolicyInvalid("m") },
	"ReadyManagementPolicyInvalid": func() Condition { return ReadyManagementPolicyInvalid("m") },
	"ReadyPaused":                  func() Condition { return ReadyPaused() },
	"ReconcileSuccess":             func() Condition { return ReconcileSuccess() },
	"Unavailable":                  func() Condition { return Unavailable() },
	"UpdateWithheldByPolicy":       func() Condition { return UpdateWithheldByPolicy("m") },
}

// declaredConstructors parses condition.go and returns every exported
// top-level function whose single result is Condition.
func declaredConstructors(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "condition.go", nil, 0)
	if err != nil {
		t.Fatalf("parse condition.go: %v", err)
	}
	var names []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || !fn.Name.IsExported() {
			continue
		}
		res := fn.Type.Results
		if res == nil || len(res.List) != 1 || len(res.List[0].Names) > 1 {
			continue
		}
		if id, ok := res.List[0].Type.(*ast.Ident); ok && id.Name == "Condition" {
			names = append(names, fn.Name.Name)
		}
	}
	sort.Strings(names)
	return names
}

func loadReadyReasons(t *testing.T) []readyReasonRow {
	t.Helper()
	raw, err := os.ReadFile(readyReasonsPath)
	if err != nil {
		t.Fatalf("read docs/ready-reasons.json: %v", err)
	}
	var doc struct {
		SchemaVersion int              `json:"schemaVersion"`
		Writer        string           `json:"writer"`
		Reasons       []readyReasonRow `json:"reasons"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("decode docs/ready-reasons.json: %v", err)
	}
	if doc.SchemaVersion != 1 {
		t.Fatalf("docs/ready-reasons.json: schemaVersion = %d, want 1", doc.SchemaVersion)
	}
	if doc.Writer != "provider-runtime" {
		t.Fatalf("docs/ready-reasons.json: top-level writer = %q, want \"provider-runtime\": this library mirrors no one else's rows", doc.Writer)
	}
	return doc.Reasons
}

// Every Ready row this library declares must be sorted into the same class by
// plumbing's tables (conditions.TerminalReadyReasons and DeliberateReadyReasons)
// as by its own clearsBy, or a reader that waits on Ready (the Helm 4 wait, the
// composition rollup) and this file disagree about whether the state can still
// clear on its own.
//
//   - Ready=True: in neither table.
//   - clearsBy outside or metadata, status False: terminal at that status.
//   - clearsBy deliberate: deliberate at that status.
//   - clearsBy controller: in neither table.
//
// A clearsBy value with no mapping here ("spec") fails the test, so a new kind
// of row is decided on purpose, not skipped.
func TestReadyReasonsJSONMatchesPlumbingTables(t *testing.T) {
	terminal := map[string]conditions.TerminalReason{}
	for _, r := range conditions.TerminalReadyReasons() {
		terminal[r.Reason] = r
	}
	deliberate := map[string]conditions.DeliberateReadyReason{}
	for _, r := range conditions.DeliberateReadyReasons() {
		deliberate[r.Reason] = r
	}

	for _, row := range loadReadyReasons(t) {
		if row.Type != "Ready" {
			continue
		}
		isTerminal := conditions.IsTerminalReadyReason(row.Status, row.Reason)
		isDeliberate := conditions.IsDeliberateReadyReason(row.Status, row.Reason)
		_, inTerminalTable := terminal[row.Reason]
		_, inDeliberateTable := deliberate[row.Reason]

		clearsBy := ""
		if row.ClearsBy != nil {
			clearsBy = *row.ClearsBy
		}
		switch {
		case row.Status == "True":
			if inTerminalTable || inDeliberateTable {
				t.Errorf("row %q: Ready=True must be in neither plumbing table, but it is listed (terminal %v, deliberate %v)", row.Reason, inTerminalTable, inDeliberateTable)
			}
		case clearsBy == "outside" || clearsBy == "metadata":
			if row.Status != "False" {
				t.Errorf("row %q: clearsBy %s with status %s has no mapping to plumbing's terminal table (only False is mapped)", row.Reason, clearsBy, row.Status)
			} else if !isTerminal {
				t.Errorf("row %q: clearsBy %s at status False must be in conditions.TerminalReadyReasons, and it is not: add it upstream or fix clearsBy", row.Reason, clearsBy)
			}
			if inDeliberateTable {
				t.Errorf("row %q: clearsBy %s, but plumbing lists it as deliberate", row.Reason, clearsBy)
			}
		case clearsBy == "deliberate":
			if !isDeliberate {
				t.Errorf("row %q: clearsBy deliberate at status %s must be in conditions.DeliberateReadyReasons at that status, and it is not", row.Reason, row.Status)
			}
			if inTerminalTable {
				t.Errorf("row %q: clearsBy deliberate, but plumbing also lists it as terminal", row.Reason)
			}
		case clearsBy == "controller":
			if inTerminalTable || inDeliberateTable {
				t.Errorf("row %q: clearsBy controller must be in neither plumbing table, but it is listed (terminal %v, deliberate %v): it would stop a wait that this controller clears by itself", row.Reason, inTerminalTable, inDeliberateTable)
			}
		default:
			t.Errorf("row %q: clearsBy %q has no mapping to plumbing's tables in this test: decide it and extend the test", row.Reason, clearsBy)
		}
	}
}

func TestConditionConstructorTableIsComplete(t *testing.T) {
	declared := map[string]bool{}
	for _, n := range declaredConstructors(t) {
		declared[n] = true
		if _, ok := conditionConstructors[n]; !ok {
			t.Errorf("condition.go declares %s() but conditionConstructors does not list it: add it to the table in this test and, if it builds a Ready condition, declare its reason in docs/ready-reasons.json", n)
		}
	}
	for n := range conditionConstructors {
		if !declared[n] {
			t.Errorf("conditionConstructors lists %s, which condition.go no longer declares: remove it from the table", n)
		}
	}
}

func TestReadyReasonsJSONMatchesConstructors(t *testing.T) {
	rows := loadReadyReasons(t)

	byReason := map[string]readyReasonRow{}
	for i, r := range rows {
		if _, dup := byReason[r.Reason]; dup {
			t.Errorf("row %d: reason %q is declared twice in docs/ready-reasons.json: keep one row", i, r.Reason)
		}
		byReason[r.Reason] = r
		if r.Type != "Ready" {
			t.Errorf("row %q: type = %q, want \"Ready\" (Synced reasons are out of scope): remove the row", r.Reason, r.Type)
		}
		if r.Writer != "provider-runtime" {
			t.Errorf("row %q: writer = %q, want \"provider-runtime\"", r.Reason, r.Writer)
		}
		switch {
		case r.Status == "True" && r.ClearsBy != nil:
			t.Errorf("row %q: status is True, so clearsBy must be absent (found %q)", r.Reason, *r.ClearsBy)
		case r.Status != "True" && r.ClearsBy == nil:
			t.Errorf("row %q: status is %s, so clearsBy is required: one of controller, outside, spec, deliberate, metadata", r.Reason, r.Status)
		case r.ClearsBy != nil:
			// "undetermined" is rejected on purpose: it needs a top-level _undetermined key this file doesn't carry.
			switch *r.ClearsBy {
			case "controller", "outside", "spec", "deliberate", "metadata":
			default:
				t.Errorf("row %q: clearsBy = %q, want one of controller, outside, spec, deliberate, metadata", r.Reason, *r.ClearsBy)
			}
		}
	}
	if !sort.SliceIsSorted(rows, func(i, j int) bool { return rows[i].Reason < rows[j].Reason }) {
		t.Error("docs/ready-reasons.json: rows are not sorted by reason: sort them")
	}

	constructed := map[string]string{} // reason -> constructor name
	for name, build := range conditionConstructors {
		c := build()
		if c.Type != TypeReady {
			continue
		}
		reason := string(c.Reason)
		constructed[reason] = name
		row, ok := byReason[reason]
		if !ok {
			t.Errorf("%s() constructs Ready reason %q, which is not declared: declare it in docs/ready-reasons.json", name, reason)
			continue
		}
		if row.Status != string(c.Status) {
			t.Errorf("%s() constructs Ready reason %q with status %s, but docs/ready-reasons.json says %s: fix the row", name, reason, c.Status, row.Status)
		}
	}
	for _, r := range rows {
		if _, ok := constructed[r.Reason]; !ok {
			t.Errorf("row %q matches no Ready constructor in condition.go: remove the stale row from docs/ready-reasons.json", r.Reason)
		}
	}
}
