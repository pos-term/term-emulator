package cli

import (
	"bytes"
	"io"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pos-term/term-emulator/internal/gpio"
	"github.com/pos-term/term-emulator/internal/queue"
)

func gpioQueue(t *testing.T, path string) *queue.Queue {
	t.Helper()
	db, err := queue.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestGPIOConsole(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpio.db")
	var out bytes.Buffer
	args := []string{"-db", path, "-terminal-id", "vm", "-gpio-step", "75", "gpio"}
	input := strings.NewReader("-\nok\n+\n+\n-\nokok\nOK\nok\nq\n+\nok\n")
	if err := Run(t.Context(), args, input, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"0.00 RUB", "Amount must be positive", "1.50 RUB", "0.75 RUB", "Expected +", "waiting for delivery"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
	db := gpioQueue(t, path)
	rows, err := db.List(t.Context(), "vm")
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected two offline payments, got %+v, %v", rows, err)
	}
	for _, row := range rows {
		if row.AmountMinor != 75 || row.SentAt != nil || row.Result != nil || !strings.Contains(out.String(), row.TransactionID) {
			t.Fatalf("unexpected offline payment: %+v, output: %s", row, &out)
		}
	}
}

func TestGPIOInvalidFlags(t *testing.T) {
	for _, args := range [][]string{{"-gpio-ok", "17"}, {"-gpio-plus", "-2"}, {"-gpio-step", "0"}, {"-gpio-chip", ""}} {
		args = append(args, "-db", filepath.Join(t.TempDir(), "gpio.db"), "gpio")
		if err := Run(t.Context(), args, strings.NewReader(""), io.Discard, io.Discard); err == nil {
			t.Errorf("accepted invalid configuration: %v", args)
		}
	}
}

func TestGPIOButtonLevels(t *testing.T) {
	db := gpioQueue(t, filepath.Join(t.TempDir(), "gpio.db"))
	p := panel{db: db, id: "pi", step: 1}
	var buttons gpio.Buttons
	now := time.Now()
	sample := func(levels [3]int, count int) {
		for range count {
			if button := buttons.Sample(now, levels); button != gpio.None {
				p.press(t.Context(), button)
			}
			now = now.Add(5 * time.Millisecond)
		}
	}
	release := [3]int{}
	plus, minus, ok := [3]int{1, 0, 0}, [3]int{0, 1, 0}, [3]int{0, 0, 1}
	sample(plus, 50) // held at startup
	sample(release, 10)
	sample(minus, 10)
	sample(release, 10)
	sample(ok, 10)
	if p.amount != 0 || !strings.Contains(p.display(), "must be positive") {
		t.Fatal(p.display())
	}
	sample(release, 10)
	sample(plus, 200)
	sample(release, 10)
	sample(plus, 10)
	sample(release, 10)
	sample(minus, 10)
	sample(release, 10)
	sample([3]int{1, 0, 1}, 10)
	sample(release, 10)
	sample(ok, 2)
	sample(release, 2)
	sample(ok, 200)
	sample(release, 3) // bounce during release
	sample(ok, 80)
	rows, err := db.List(t.Context(), "pi")
	if err != nil || len(rows) != 1 || rows[0].AmountMinor != 1 {
		t.Fatalf("expected one payment after bounce and hold: %+v, %v", rows, err)
	}
	sample(release, 10)
	sample(ok, 10)
	rows, err = db.List(t.Context(), "pi")
	if err != nil || len(rows) != 2 || rows[1].AmountMinor != 1 || rows[0].TransactionID == rows[1].TransactionID {
		t.Fatalf("expected a separate second payment: %+v, %v", rows, err)
	}
}

func TestGPIOIndicator(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "gpio.db")
	p := panel{db: gpioQueue(t, path), id: "pi", step: 15050}
	worker := gpioQueue(t, path)
	check := func(id, state string) {
		t.Helper()
		p.refresh(ctx)
		if !strings.Contains(p.display(), id+" "+state) {
			t.Fatalf("expected %s %s, got %s", id, state, p.display())
		}
	}
	save := func(id string, result queue.Result) {
		t.Helper()
		result.ProcessedAt = "2026-12-01T10:15:31.005Z"
		if saved, err := worker.SaveResult(ctx, p.id, id, result); err != nil || !saved {
			t.Fatalf("save result: %v, %v", saved, err)
		}
	}
	p.press(ctx, gpio.Plus)
	p.press(ctx, gpio.OK)
	first := p.last.TransactionID
	check(first, "waiting for delivery")
	p.press(ctx, gpio.OK)
	second := p.last.TransactionID
	if err := worker.MarkSent(ctx, p.id, second); err != nil {
		t.Fatal(err)
	}
	check(second, "waiting for decision")
	// Neither an unrelated newer row nor a late result can change the selection.
	if _, err := worker.Enqueue(ctx, p.id, 100); err != nil {
		t.Fatal(err)
	}
	before := p.display()
	save(first, queue.Result{Status: "success"})
	check(second, "waiting for decision")
	if p.display() != before {
		t.Fatalf("late result changed the display: %s", p.display())
	}
	reason := "LIMIT_EXCEEDED"
	save(second, queue.Result{Status: "failed", Reason: &reason})
	check(second, "failed LIMIT_EXCEEDED")

	p.press(ctx, gpio.OK)
	third := p.last.TransactionID
	save(third, queue.Result{Status: "success"}) // result before sent_at
	p.press(ctx, gpio.Plus)
	check(third, "success")
	if !strings.Contains(p.display(), "301.00 RUB | Last: 150.50 RUB") {
		t.Fatal(p.display())
	}
}

func TestGPIOStorageErrorAndOverflow(t *testing.T) {
	ctx := t.Context()
	db := gpioQueue(t, filepath.Join(t.TempDir(), "gpio.db"))
	p := panel{db: db, id: "pi", step: math.MaxInt64}
	p.press(ctx, gpio.Plus)
	p.press(ctx, gpio.Plus)
	if p.amount != math.MaxInt64 || !strings.Contains(p.display(), "too large") {
		t.Fatal(p.display())
	}
	p.press(ctx, gpio.OK)
	id := p.last.TransactionID
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	p.press(ctx, gpio.OK)
	p.refresh(ctx)
	if id == "" || p.last.TransactionID != id || !strings.Contains(p.display(), "SQLite save error") ||
		!strings.Contains(p.display(), "SQLite read error") || strings.Contains(p.display(), "failed") {
		t.Fatal(p.display())
	}
}
