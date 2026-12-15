package libgm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

// relay is a fake Google relay, plus the ack loop and pinger of a client that uses
// it. ack and ping return the status for a request sent that long after the start.
// Status 0 is a network error.
type relay struct {
	ack, ping func(time.Duration) int
	cli       *Client
	pinger    *dittoPinger
	stop      func()

	start  time.Time
	mu     sync.Mutex
	pings  []time.Duration
	events []string
}

func always(status int) func(time.Duration) int {
	return func(time.Duration) int { return status }
}

func (r *relay) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	elapsed := time.Since(r.start)
	status := 0
	switch path.Base(req.URL.Path) {
	case "AckMessages":
		status = r.ack(elapsed)
	case "SendMessage":
		r.pings = append(r.pings, elapsed)
		status = r.ping(elapsed)
	}
	if status == 0 {
		return nil, errors.New("network is down")
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {ContentTypeProtobuf}},
		Body:       http.NoBody,
		Request:    req,
	}, nil
}

func (r *relay) record(evt any) {
	name := fmt.Sprintf("%T", evt)
	if failed, ok := evt.(*events.PingFailed); ok {
		var httpErr events.HTTPError
		if errors.As(failed.Error, &httpErr) {
			name = fmt.Sprintf("ping failed with %d", httpErr.Resp.StatusCode)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf("%v %s", time.Since(r.start), name))
}

// startRelay runs the real ack loop and the real pinger. It must be called in a
// synctest bubble.
func startRelay(t *testing.T, pingInterval time.Duration, ack, ping func(time.Duration) int) *relay {
	t.Helper()
	r := &relay{ack: ack, ping: ping, start: time.Now()}
	r.cli = newHTTPStubClient(r)
	r.cli.SetEventHandler(r.record)
	r.cli.bumpNextDataReceiveCheck(24 * time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	stop := make(chan struct{})
	r.pinger = &dittoPinger{
		client: r.cli, pingInterval: pingInterval, alertTimeoutCount: 4,
		stop: stop, log: &r.cli.Logger, ctx: ctx, reconnectCtx: ctx,
	}
	go r.pinger.Loop()
	r.cli.sessionHandler.startAckInterval()
	r.stop = sync.OnceFunc(func() {
		close(stop)
		cancel()
		r.cli.sessionHandler.stopAckInterval()
		// An ack that is retrying a server error can't be canceled. Let it finish, as
		// the bubble can't end before its goroutines do.
		time.Sleep(ServerErrorMaxAttempts * ServerErrorRetryInterval)
	})
	return r
}

// sleepUntil moves the fake clock to the given time after the start.
func (r *relay) sleepUntil(elapsed time.Duration) {
	time.Sleep(elapsed - time.Since(r.start))
	synctest.Wait()
}

func (r *relay) check(t *testing.T, wantPings []time.Duration, wantEvents []string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.pings, wantPings) {
		t.Errorf("pings at %v, want %v", r.pings, wantPings)
	}
	if !slices.Equal(r.events, wantEvents) {
		t.Errorf("events = %q, want %q", r.events, wantEvents)
	}
}

// The first ack goes out at 5s. While its 401s continue, pings stay 30s apart.
func TestUnauthorizedAckPingsEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startRelay(t, time.Minute, always(http.StatusUnauthorized), always(http.StatusUnauthorized))
		defer r.stop()
		r.cli.sessionHandler.queueMessageAck("message")
		r.sleepUntil(42 * time.Second)
		r.check(t, []time.Duration{10 * time.Second, 40 * time.Second},
			[]string{"10s ping failed with 401", "40s ping failed with 401"})
	})
}

func TestOtherAckResultsKeepTheSchedule(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusForbidden, http.StatusServiceUnavailable, 0} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := startRelay(t, time.Minute, always(status), always(http.StatusOK))
				defer r.stop()
				r.cli.sessionHandler.queueMessageAck("message")
				r.sleepUntil(62 * time.Second)
				r.check(t, []time.Duration{time.Minute}, nil)
			})
		})
	}
}

// Cookies replaced after the ack failed must not be reported as expired.
func TestReplacedCookiesAreNotReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replacedAt7s := func(elapsed time.Duration) int {
			if elapsed < 7*time.Second {
				return http.StatusUnauthorized
			}
			return http.StatusOK
		}
		r := startRelay(t, time.Minute, replacedAt7s, replacedAt7s)
		defer r.stop()
		r.cli.sessionHandler.queueMessageAck("message")
		r.sleepUntil(42 * time.Second)
		r.check(t, []time.Duration{10 * time.Second}, nil)
	})
}

func TestLogoutArrivesBeforeTheEarlyPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startRelay(t, time.Minute, always(http.StatusUnauthorized), always(http.StatusUnauthorized))
		defer r.stop()
		logout := r.cli.encodeFrame(t, frame{
			requestID: "logout", action: gmproto.ActionType_GET_UPDATES, unencrypted: hackyLoggedOutBytes,
		})
		r.cli.sessionHandler.queueMessageAck("message")
		r.sleepUntil(9 * time.Second)
		r.cli.HandleRPCMsg(logout)
		r.sleepUntil(12 * time.Second)
		r.check(t, []time.Duration{10 * time.Second},
			[]string{"9s *events.GaiaLoggedOut", "10s ping failed with 401"})
	})
}

// The regular ping went out at 40s, so the 401 at 60s is too soon for another. The
// next one must still go out at 80s.
func TestSkippedEarlyPingKeepsTheSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rejectedAt60s := func(elapsed time.Duration) int {
			if elapsed == time.Minute {
				return http.StatusUnauthorized
			}
			return http.StatusOK
		}
		r := startRelay(t, 40*time.Second, rejectedAt60s, always(http.StatusOK))
		defer r.stop()
		r.sleepUntil(57 * time.Second)
		r.cli.sessionHandler.queueMessageAck("message")
		r.sleepUntil(85 * time.Second)
		r.check(t, []time.Duration{40 * time.Second, 80 * time.Second}, nil)
	})
}

func TestNoEarlyPingDuringRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startRelay(t, time.Minute, always(http.StatusUnauthorized), always(http.StatusUnauthorized))
		defer r.stop()
		r.pinger.recovering.Store(true)
		r.cli.sessionHandler.queueMessageAck("message")
		r.sleepUntil(42 * time.Second)
		r.check(t, nil, nil)
	})
}

func TestNoEarlyPingAfterDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startRelay(t, time.Minute, always(http.StatusUnauthorized), always(http.StatusUnauthorized))
		defer r.stop()
		r.cli.sessionHandler.queueMessageAck("message")
		r.sleepUntil(7 * time.Second)
		r.stop()
		r.sleepUntil(42 * time.Second)
		r.check(t, nil, nil)
	})
}

func TestSetEventHandlerReplacesAndClears(t *testing.T) {
	cli := newHTTPStubClient(&relay{})
	var first, second int
	cli.SetEventHandler(func(any) { first++ })
	cli.triggerEvent(&events.NoDataReceived{})
	cli.SetEventHandler(nil)
	cli.triggerEvent(&events.NoDataReceived{})
	cli.SetEventHandler(func(any) { second++ })
	cli.triggerEvent(&events.NoDataReceived{})
	if first != 1 || second != 1 {
		t.Fatalf("handlers got %d and %d events, want 1 and 1", first, second)
	}
}

// The handler can be replaced while a background ping is reporting.
func TestSetEventHandlerDuringEvents(t *testing.T) {
	cli := newHTTPStubClient(&relay{})
	var delivered atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			cli.triggerEvent(&events.NoDataReceived{})
		}
	}()
	for range 1000 {
		cli.SetEventHandler(nil)
		cli.SetEventHandler(func(any) { delivered.Add(1) })
	}
	<-done
}
