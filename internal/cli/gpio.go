package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/pos-term/term-emulator/internal/gpio"
	"github.com/pos-term/term-emulator/internal/queue"
)

type gpioConfig struct {
	chip string
	pins [3]int
	step int64
}

func (c gpioConfig) validate() error {
	if c.step <= 0 {
		return errors.New("-gpio-step must be positive")
	}
	if strings.TrimSpace(c.chip) == "" {
		return errors.New("-gpio-chip cannot be empty")
	}
	plus, minus, ok := c.pins[0], c.pins[1], c.pins[2]
	if plus < 0 || minus < 0 || ok < 0 || plus == minus || plus == ok || minus == ok {
		return errors.New("GPIO lines must be distinct and non-negative")
	}
	return nil
}

func runGPIO(ctx context.Context, db *queue.Queue, id string, cfg gpioConfig, in io.Reader, out io.Writer) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	var input <-chan consoleEvent
	var samples <-chan time.Time
	var lines gpio.Lines
	if cfg.chip == "console" {
		if _, err := fmt.Fprintln(out, "Virtual buttons: +, -, ok (one per line), q to quit"); err != nil {
			return err
		}
		input = consoleButtons(ctx, in)
	} else {
		var err error
		lines, err = gpio.Open(cfg.chip, cfg.pins)
		if err != nil {
			return fmt.Errorf("open %s lines %v: %w", cfg.chip, cfg.pins, err)
		}
		defer lines.Close()
		poll := time.NewTicker(5 * time.Millisecond)
		defer poll.Stop()
		samples = poll.C
	}

	refresh := time.NewTicker(250 * time.Millisecond)
	defer refresh.Stop()
	var buttons gpio.Buttons
	screen := panel{db: db, id: id, step: cfg.step}
	shown := screen.display()
	if _, err := fmt.Fprintln(out, shown); err != nil {
		return err
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case event, open := <-input:
			if !open || event.err != nil {
				return event.err
			}
			if event.button == gpio.None {
				if _, err := fmt.Fprintln(out, "Expected +, -, ok or q"); err != nil {
					return err
				}
				continue
			}
			screen.press(ctx, event.button)
		case <-samples:
			var levels [3]int
			if err := lines.Values(levels[:]); err != nil {
				return fmt.Errorf("read buttons: %w", err)
			}
			button := buttons.Sample(time.Now(), levels)
			if button == gpio.None {
				continue
			}
			screen.press(ctx, button)
		case <-refresh.C:
			screen.refresh(ctx)
			if screen.display() == shown {
				continue
			}
		}
		shown = screen.display()
		if _, err := fmt.Fprintln(out, shown); err != nil {
			return err
		}
	}
	return nil
}

type consoleEvent struct {
	button gpio.Button
	err    error
}

// Read complete virtual clicks without blocking status updates while idle.
func consoleButtons(ctx context.Context, in io.Reader) <-chan consoleEvent {
	events := make(chan consoleEvent)
	go func() {
		defer close(events)
		scanner := bufio.NewScanner(in)
		for scanner.Scan() {
			var button gpio.Button
			switch strings.ToLower(strings.TrimSpace(scanner.Text())) {
			case "+":
				button = gpio.Plus
			case "-", "−":
				button = gpio.Minus
			case "ok":
				button = gpio.OK
			case "q":
				return
			}
			select {
			case events <- consoleEvent{button: button}:
			case <-ctx.Done():
				return
			}
		}
		if err := scanner.Err(); err != nil {
			select {
			case events <- consoleEvent{err: err}:
			case <-ctx.Done():
			}
		}
	}()
	return events
}
