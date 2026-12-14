package libgm

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestWaitLongPollStopped(t *testing.T) {
	cli, _ := newTestClient(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := cli.WaitLongPollStopped(ctx); err != nil {
			t.Fatalf("idle wait returned %v", err)
		}

		finishFirst := cli.registerLongPoll()
		canceled, stop := context.WithCancel(ctx)
		stop()
		if err := cli.WaitLongPollStopped(canceled); err != canceled.Err() {
			t.Fatalf("canceled wait returned %v, want %v", err, canceled.Err())
		}

		finishSecond := cli.registerLongPoll()
		result := make(chan error, 1)
		go func() { result <- cli.WaitLongPollStopped(ctx) }()
		synctest.Wait()
		finishFirst()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("wait returned %v with a reader still active", err)
		default:
		}

		// A reconnect after the wait started must not extend it.
		finishLater := cli.registerLongPoll()
		defer finishLater()
		finishSecond()
		if err := <-result; err != nil {
			t.Fatalf("wait after both original readers stopped returned %v", err)
		}
	})
}
