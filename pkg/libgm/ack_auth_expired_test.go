package libgm

import (
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

// ackServer gives each ack the next status in the list, then repeats the last
// one. Status 0 is a network error. A server error is retried within one ack, so
// it answers every attempt of that ack.
type ackServer struct {
	statuses []int

	mu       sync.Mutex
	acks     int
	attempts int
}

func (s *ackServer) ackCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acks
}

// eventLog collects events. The ack loop and the test goroutine both deliver
// them, so it is locked.
type eventLog[T any] struct {
	mu      sync.Mutex
	entries []T
}

func (l *eventLog[T]) add(entry T) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

func (l *eventLog[T]) all() []T {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.entries)
}

func (s *ackServer) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status := s.statuses[min(s.acks, len(s.statuses)-1)]
	s.attempts++
	if status < 500 || s.attempts == ServerErrorMaxAttempts {
		s.acks++
		s.attempts = 0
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

// runAckLoop queues one ack, runs the real periodic ack loop in fake time for
// the given number of ticks, and returns when each AuthExpired event arrived.
func runAckLoop(t *testing.T, ticks int, statuses ...int) []time.Duration {
	t.Helper()
	var at eventLog[time.Duration]
	synctest.Test(t, func(t *testing.T) {
		server := &ackServer{statuses: statuses}
		cli := newHTTPStubClient(server)
		start := time.Now()
		cli.SetEventHandler(func(evt any) {
			expired, ok := evt.(*events.AuthExpired)
			if !ok {
				t.Errorf("unexpected event %T", evt)
				return
			}
			var httpErr events.HTTPError
			if !errors.As(expired.Error, &httpErr) || httpErr.Resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("AuthExpired error = %v, want the HTTP 401", expired.Error)
			}
			at.add(time.Since(start))
		})
		cli.sessionHandler.queueMessageAck("message")
		cli.sessionHandler.startAckInterval()
		for range ticks {
			time.Sleep(5 * time.Second)
			synctest.Wait()
			// A successful ack empties the queue, and an empty queue sends nothing.
			cli.sessionHandler.queueMessageAck("message")
		}
		cli.sessionHandler.stopAckInterval()
		time.Sleep(5 * time.Second) // let the last ack finish its retries
		synctest.Wait()
		if got := server.ackCount(); got != ticks {
			t.Errorf("sent %d acks, want %d", got, ticks)
		}
	})
	return at.all()
}

func TestAckLoopReportsAuthExpired(t *testing.T) {
	const ok, unauthorized, unavailable, offline = http.StatusOK, http.StatusUnauthorized, http.StatusServiceUnavailable, 0
	tests := []struct {
		name     string
		statuses []int
		want     []time.Duration
	}{
		{"one 401 then success", []int{unauthorized, ok, ok, ok}, nil},
		{"second 401 in a row", []int{unauthorized, unauthorized, ok, ok}, []time.Duration{10 * time.Second}},
		{"repeats while 401s continue", []int{unauthorized}, []time.Duration{10 * time.Second, 15 * time.Second, 20 * time.Second}},
		{"success between 401s starts over", []int{unauthorized, ok, unauthorized, unauthorized}, []time.Duration{20 * time.Second}},
		{"server error between 401s starts over", []int{unauthorized, unavailable, unauthorized, ok}, nil},
		{"network error between 401s starts over", []int{unauthorized, offline, unauthorized, ok}, nil},
		{"server errors only", []int{unavailable}, nil},
		{"network errors only", []int{offline}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := runAckLoop(t, 4, tt.statuses...); !slices.Equal(got, tt.want) {
				t.Errorf("AuthExpired at %v, want %v", got, tt.want)
			}
		})
	}
}

// Acks also go out outside the periodic loop, so two failures can be moments
// apart. Those must not count as a lasting rejection.
func TestAckAuthExpiredGoesByTimeNotAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := newHTTPStubClient(&ackServer{statuses: []int{http.StatusUnauthorized}})
		var reported atomic.Int32
		cli.SetEventHandler(func(any) { reported.Add(1) })
		cli.sessionHandler.queueMessageAck("message")
		for range 5 {
			cli.sessionHandler.sendAckRequest()
		}
		if got := reported.Load(); got != 0 {
			t.Fatalf("reported %d times for 401s at one instant, want 0", got)
		}
		time.Sleep(ackUnauthorizedGrace)
		cli.sessionHandler.sendAckRequest()
		if got := reported.Load(); got != 1 {
			t.Fatalf("reported %d times after the grace period, want 1", got)
		}
	})
}

// A 401 from before a disconnect must not make the first one after it count as
// the second: the cookies may have been replaced in between.
func TestAckAuthExpiredStartsOverAfterDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := newHTTPStubClient(&ackServer{statuses: []int{http.StatusUnauthorized}})
		var reported atomic.Int32
		cli.SetEventHandler(func(any) { reported.Add(1) })
		cli.sessionHandler.queueMessageAck("message")
		tick := func() {
			time.Sleep(5 * time.Second)
			synctest.Wait()
		}
		cli.sessionHandler.startAckInterval()
		tick()
		cli.Disconnect()
		time.Sleep(time.Minute)
		cli.sessionHandler.startAckInterval()
		tick()
		if got := reported.Load(); got != 0 {
			t.Errorf("reported %d times at the first 401 after reconnecting, want 0", got)
		}
		tick()
		if got := reported.Load(); got != 1 {
			t.Errorf("reported %d times at the second 401 after reconnecting, want 1", got)
		}
		cli.Disconnect()
	})
}

// On a chosen logout, acks can get a 401 before the logout frame arrives. The
// logout must reach the handler first.
func TestGaiaLoggedOutArrivesBeforeAuthExpired(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := newHTTPStubClient(&ackServer{statuses: []int{http.StatusUnauthorized}})
		logout := cli.encodeFrame(t, frame{
			requestID: "logout", action: gmproto.ActionType_GET_UPDATES, unencrypted: hackyLoggedOutBytes,
		})
		var order eventLog[string]
		cli.SetEventHandler(func(evt any) {
			switch evt.(type) {
			case *events.GaiaLoggedOut:
				order.add("logout")
			case *events.AuthExpired:
				order.add("expired")
			default:
				t.Errorf("unexpected event %T", evt)
			}
		})
		cli.sessionHandler.queueMessageAck("message")
		cli.sessionHandler.startAckInterval()
		time.Sleep(5 * time.Second) // the first 401
		synctest.Wait()
		time.Sleep(3 * time.Second)
		cli.HandleRPCMsg(logout) // also sends its own ack at once: another 401
		if got, want := order.all(), []string{"logout"}; !slices.Equal(got, want) {
			t.Fatalf("events = %q after the logout, want %q", got, want)
		}
		time.Sleep(2 * time.Second) // the next periodic 401
		synctest.Wait()
		cli.sessionHandler.stopAckInterval()
		if got, want := order.all(), []string{"logout", "expired"}; !slices.Equal(got, want) {
			t.Fatalf("events = %q, want %q", got, want)
		}
	})
}

// OpenMessage clears the handler while the ack loop may be reporting.
func TestSetEventHandlerDuringEvents(t *testing.T) {
	cli := newHTTPStubClient(&ackServer{statuses: []int{http.StatusOK}})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			cli.triggerEvent(&events.AuthExpired{})
		}
	}()
	for range 1000 {
		cli.SetEventHandler(nil)
		cli.SetEventHandler(func(any) {})
	}
	<-done
}
