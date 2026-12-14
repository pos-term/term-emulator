package cli

import (
	"context"
	"fmt"
	"math"

	"github.com/pos-term/term-emulator/internal/gpio"
	"github.com/pos-term/term-emulator/internal/queue"
)

type panel struct {
	db   *queue.Queue
	id   string
	step int64

	amount    int64
	message   string
	last      queue.Payment
	readError string
}

func (p *panel) press(ctx context.Context, button gpio.Button) {
	p.message = ""
	switch button {
	case gpio.Plus:
		if p.amount > math.MaxInt64-p.step {
			p.message = "Amount too large"
			return
		}
		p.amount += p.step
	case gpio.Minus:
		p.amount = max(0, p.amount-p.step)
	case gpio.OK:
		if p.amount == 0 {
			p.message = "Amount must be positive"
			return
		}
		tx, err := p.db.Enqueue(ctx, p.id, p.amount)
		if err != nil {
			p.message = "SQLite save error: " + err.Error()
			return
		}
		p.last = queue.Payment{Transaction: tx}
		p.readError = ""
	}
}

func (p *panel) refresh(ctx context.Context) {
	if p.last.TransactionID == "" || p.last.Result != nil {
		return
	}
	payment, err := p.db.Get(ctx, p.id, p.last.TransactionID)
	if err != nil {
		p.readError = "SQLite read error: " + err.Error()
		return
	}
	p.last, p.readError = payment, ""
}

func (p *panel) display() string {
	line := fmt.Sprintf("Amount: %d.%02d RUB", p.amount/100, p.amount%100)
	if p.message != "" {
		line += " | " + p.message
	}
	if p.last.TransactionID == "" {
		return line
	}
	state := "waiting for delivery"
	switch {
	case p.readError != "":
		state = p.readError
	case p.last.Result != nil:
		state = p.last.Result.Status
		if reason := p.last.Result.Reason; reason != nil {
			state += " " + *reason
		}
	case p.last.SentAt != nil:
		state = "waiting for decision"
	}
	return fmt.Sprintf("%s | Last: %d.%02d RUB %s %s", line, p.last.AmountMinor/100,
		p.last.AmountMinor%100, p.last.TransactionID, state)
}
