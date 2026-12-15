package libgm

import (
	"sync/atomic"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
)

func TestSetEventHandlerReplacesAndClears(t *testing.T) {
	cli := &Client{}
	var first, second int
	expect := func(step string, wantFirst, wantSecond int) {
		t.Helper()
		first, second = 0, 0
		cli.triggerEvent(&events.NoDataReceived{})
		cli.triggerEvent(&events.NoDataReceived{})
		if first != wantFirst || second != wantSecond {
			t.Fatalf("%s: handlers got %d and %d events, want %d and %d", step, first, second, wantFirst, wantSecond)
		}
	}
	expect("no handler yet", 0, 0)
	cli.SetEventHandler(func(any) { first++ })
	expect("first handler", 2, 0)
	cli.SetEventHandler(func(any) { second++ })
	expect("replaced", 0, 2)
	cli.SetEventHandler(nil)
	expect("cleared", 0, 0)
	cli.SetEventHandler(func(any) { first++ })
	expect("set again", 2, 0)
}

// A change made while the handler is running holds once it returns.
func TestSetEventHandlerFromTheHandler(t *testing.T) {
	cli := &Client{}
	var first, second int
	cli.SetEventHandler(func(any) {
		first++
		cli.SetEventHandler(func(any) {
			second++
			cli.SetEventHandler(nil)
		})
	})
	for range 4 {
		cli.triggerEvent(&events.NoDataReceived{})
	}
	if first != 1 || second != 1 {
		t.Fatalf("handlers got %d and %d events, want 1 each", first, second)
	}
}

// An app can replace or clear the handler while a background ping is reporting.
// Replacing it must not lose an event. Run with the race detector.
func TestSetEventHandlerDuringEvents(t *testing.T) {
	const count = 10_000
	for _, clears := range []bool{false, true} {
		cli := &Client{}
		var delivered atomic.Int32
		handler := func(any) { delivered.Add(1) }
		cli.SetEventHandler(handler)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range count {
				cli.triggerEvent(&events.NoDataReceived{})
			}
		}()
		for running := true; running; {
			select {
			case <-done:
				running = false
			default:
				if clears {
					cli.SetEventHandler(nil)
				}
				cli.SetEventHandler(handler)
			}
		}
		if got := delivered.Load(); !clears && got != count {
			t.Fatalf("delivered %d of %d events while the handler was replaced", got, count)
		}
	}
}
