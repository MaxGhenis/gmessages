package libgm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	neturl "net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

type testRoundTripFunc func(*http.Request) (*http.Response, error)

func (f testRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type errReader struct {
	data []byte
	read bool
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if !r.read && len(r.data) > 0 {
		r.read = true
		n := copy(p, r.data)
		return n, nil
	}
	return 0, r.err
}

func (r *errReader) Close() error { return nil }

func newHTTPStubClient(rt http.RoundTripper) *Client {
	auth := NewAuthData()
	auth.TachyonAuthToken = []byte("token")
	auth.Browser = &gmproto.Device{SourceID: "browser"}
	auth.Mobile = &gmproto.Device{SourceID: "mobile"}
	cli := NewClient(auth, nil, zerolog.Nop(), exhttp.ClientSettings{
		TransportOverride: func(exhttp.ClientSettings) http.RoundTripper {
			return rt
		},
	})
	cli.SetEventHandler(func(any) {})
	return cli
}

// P0 regression: once an account-container-only frame arrives for a listing,
// a subsequent bare header must NOT claim the waiter as an empty success; a
// real encrypted response arriving within grace must still be delivered.
func TestAccountContainerThenBareHeaderThenRealPage(t *testing.T) {
	cli, _ := newTestClient(t)
	cli.SetResponsePayloadGrace(500 * time.Millisecond)

	const reqID = "req-three-frame"
	ch := cli.sessionHandler.waitResponse(reqID, gmproto.ActionType_LIST_CONVERSATIONS)

	// 1. Account-container-only frame (field 11, no field 8).
	cli.HandleRPCMsg(cli.encodeFrame(t, frame{
		requestID: reqID,
		action:    gmproto.ActionType_LIST_CONVERSATIONS,
		account:   testAccount,
	}))

	// 2. Bare header frame (no field 5/8/11) — must also be rejected once f1
	// marked this waiter as having received a payload-less frame.
	cli.HandleRPCMsg(cli.encodeFrame(t, frame{
		requestID: reqID,
		action:    gmproto.ActionType_LIST_CONVERSATIONS,
	}))

	select {
	case got := <-ch:
		t.Fatalf("bare header after account-container frame prematurely completed waiter: %+v", got)
	case <-time.After(30 * time.Millisecond):
	}

	// 3. Real encrypted page arrives within grace and must be delivered intact.
	want := &gmproto.ListConversationsResponse{
		Conversations: []*gmproto.Conversation{{ConversationID: "conv-real"}},
	}
	cli.HandleRPCMsg(cli.encodeFrame(t, frame{
		requestID: reqID,
		action:    gmproto.ActionType_LIST_CONVERSATIONS,
		payload:   want,
	}))

	resp, err := cli.sessionHandler.waitForResponse(context.Background(), reqID, ch, false)
	if err != nil {
		t.Fatalf("waitForResponse() error = %v", err)
	}
	got, err := typedResponse[*gmproto.ListConversationsResponse](resp, nil)
	if err != nil {
		t.Fatalf("typedResponse() error = %v", err)
	}
	if len(got.GetConversations()) != 1 || got.GetConversations()[0].GetConversationID() != "conv-real" {
		t.Fatalf("got conversations %+v, want [conv-real]", got.GetConversations())
	}
}

// P1 regression: a whole-call context.DeadlineExceeded during payload grace
// preserves *ResponsePayloadError (account-switch evidence), while explicit
// context.Canceled still returns context.Canceled (wrapped in PhoneWaitCanceledError).
func TestDeadlineDuringPayloadGracePreservesPayloadError(t *testing.T) {
	cli, _ := newTestClient(t)
	cli.SetResponsePayloadGrace(2 * time.Second)

	const reqID = "req-deadline-grace"
	ch := cli.sessionHandler.waitResponse(reqID, gmproto.ActionType_GET_CONVERSATION)
	cli.HandleRPCMsg(cli.encodeFrame(t, frame{
		requestID: reqID,
		action:    gmproto.ActionType_GET_CONVERSATION,
		account:   testAccount,
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	_, err := cli.sessionHandler.waitForResponse(ctx, reqID, ch, false)
	var payloadErr *ResponsePayloadError
	if !errors.As(err, &payloadErr) || !payloadErr.AccountSwitch {
		t.Fatalf("waitForResponse() error = %v, want *ResponsePayloadError with AccountSwitch=true", err)
	}
}

// P1 regression: receiveResponse publishes to the buffered waiter channel
// BEFORE running synchronous liveness callbacks, so a slow callback cannot
// stall hardTimer timeout or Disconnect cleanup.
func TestClaimedResponseDeliversBeforeCallback(t *testing.T) {
	cli, _ := newTestClient(t)
	cli.phone.notRespondingSent = true // causes onPhoneActivity to invoke evHandler

	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	cli.SetEventHandler(func(evt any) {
		if _, ok := evt.(*events.PhoneRespondingAgain); ok {
			close(callbackEntered)
			<-releaseCallback
		}
	})

	const reqID = "req-callback-block"
	ch := cli.sessionHandler.waitResponse(reqID, gmproto.ActionType_GET_CONVERSATION)
	payload := &gmproto.GetConversationResponse{
		Conversation: &gmproto.Conversation{ConversationID: "conv-1"},
	}
	msg := cli.encodeFrame(t, frame{
		requestID: reqID,
		action:    gmproto.ActionType_GET_CONVERSATION,
		payload:   payload,
	})

	go cli.HandleRPCMsg(msg)
	<-callbackEntered
	if !slices.Contains(cli.sessionHandler.ackMap, msg.ResponseID) {
		t.Errorf("ack for %s missing while the liveness callback is blocked", msg.ResponseID)
	}

	// Even while evHandler is still blocked, the response is already in ch!
	cli.SetResponseHardTimeout(25 * time.Millisecond)
	resp, err := cli.sessionHandler.waitForResponse(context.Background(), reqID, ch, false)
	close(releaseCallback)
	if err != nil {
		t.Fatalf("waitForResponse() error = %v, want delivered response before callback finishes", err)
	}
	got, err := typedResponse[*gmproto.GetConversationResponse](resp, nil)
	if err != nil || got.GetConversation().GetConversationID() != "conv-1" {
		t.Fatalf("got = (%+v, %v), want conv-1", got, err)
	}
}

// P1 regression: context expiry during HTTP 5xx retry backoff returns a typed
// *url.Error carrying events.HTTPError (NOT bare context.DeadlineExceeded and
// NOT *PhoneWaitCanceledError).
func TestRelayRetryExpiryReturnsTypedHTTPError(t *testing.T) {
	cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Status:     "503 Service Unavailable",
			Header:     http.Header{"Content-Type": []string{"text/plain"}},
			Body:       io.NopCloser(bytes.NewReader([]byte("unavailable"))),
			Request:    req,
		}, nil
	}))
	t.Cleanup(cli.Disconnect)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := cli.IsBugleDefault(ctx)
	if err == nil {
		t.Fatal("IsBugleDefault unexpectedly succeeded")
	}
	var urlErr *neturl.Error
	if !errors.As(err, &urlErr) {
		t.Fatalf("err = %T (%v), want *url.Error", err, err)
	}
	var httpErr events.HTTPError
	if !errors.As(err, &httpErr) || httpErr.Resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("err = %v, want embedded events.HTTPError 503", err)
	}
	var waitErr *PhoneWaitCanceledError
	if errors.As(err, &waitErr) {
		t.Fatalf("relay 503 retry expiry must not return PhoneWaitCanceledError: %v", err)
	}
}

// P1 regression: HTTP 401 headers followed by a body that blocks until
// cancellation must surface events.HTTPError{401} immediately without waiting
// for the body or the caller deadline, and close the response body; other
// non-2xx truncated bodies still retain both events.HTTPError and the read error.
func TestStalled401BodyRetainsHTTPErrorStatus(t *testing.T) {
	t.Run("401_blocking_body_returns_immediately", func(t *testing.T) {
		var closed atomic.Bool
		blockBody := &blockingCloseBody{closed: &closed}
		cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
			blockBody.ctx = req.Context()
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Status:     "401 Unauthorized",
				Header:     http.Header{"Content-Type": []string{"text/plain"}},
				Body:       blockBody,
				Request:    req,
			}, nil
		}))
		t.Cleanup(cli.Disconnect)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		start := time.Now()
		_, err := cli.IsBugleDefault(ctx)
		if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
			t.Fatalf("IsBugleDefault blocked for %v on stalled 401 body", elapsed)
		}
		var httpErr events.HTTPError
		if !errors.As(err, &httpErr) || httpErr.Resp == nil || httpErr.Resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("err = %v, want immediate events.HTTPError 401", err)
		}
		if !closed.Load() {
			t.Fatal("401 response body was not closed")
		}
	})

	t.Run("non_relay_401_preserves_decoded_invalid_credentials", func(t *testing.T) {
		rawErrBody, err := proto.Marshal(events.ErrInvalidCredentials.Data)
		if err != nil {
			t.Fatalf("marshal error response: %v", err)
		}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://example.invalid/refresh", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp := &http.Response{
			StatusCode: http.StatusUnauthorized,
			Status:     "401 Unauthorized",
			Header:     http.Header{"Content-Type": []string{ContentTypeProtobuf}},
			Body:       io.NopCloser(bytes.NewReader(rawErrBody)),
			Request:    req,
		}
		_, err = typedHTTPResponse[*gmproto.RegisterRefreshResponse](resp, nil)
		if !errors.Is(err, events.ErrInvalidCredentials) {
			t.Fatalf("typedHTTPResponse(401) err = %v, want events.ErrInvalidCredentials", err)
		}
		var httpErr events.HTTPError
		if !errors.As(err, &httpErr) || httpErr.Resp == nil || httpErr.Resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("typedHTTPResponse(401) missing unwrapped HTTPError 401: %v", err)
		}
	})

	t.Run("non_401_truncated_body_retains_status_and_read_error", func(t *testing.T) {
		cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusForbidden,
				Status:     "403 Forbidden",
				Header:     http.Header{"Content-Type": []string{"text/plain"}},
				Body:       &errReader{data: []byte("DENIED"), err: io.ErrUnexpectedEOF},
				Request:    req,
			}, nil
		}))
		t.Cleanup(cli.Disconnect)

		_, err := cli.IsBugleDefault(context.Background())
		var httpErr events.HTTPError
		if !errors.As(err, &httpErr) || httpErr.Resp == nil || httpErr.Resp.StatusCode != http.StatusForbidden {
			t.Fatalf("err = %v, want events.HTTPError 403 retained alongside body read error", err)
		}
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want underlying io.ErrUnexpectedEOF preserved", err)
		}
	})
}

type blockingCloseBody struct {
	ctx    context.Context
	closed *atomic.Bool
}

func (b *blockingCloseBody) Read([]byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *blockingCloseBody) Close() error {
	b.closed.Store(true)
	return nil
}

// P1 regression (round 3): centralize result precedence across all waitForResponse
// receive paths so (a) a buffered ResponsePayloadError is NEVER discarded when
// hardTimer and a deadline ctx are simultaneously ready, and (b) explicit
// context.Canceled wins deterministically even when a grace error is buffered.
func TestWaitResultPrecedenceOnTimerAndCancelTies(t *testing.T) {
	t.Run("deadline_plus_hard_timer_preserves_buffered_payload_error", func(t *testing.T) {
		for i := 0; i < 100; i++ {
			cli, _ := newTestClient(t)
			cli.SetResponseHardTimeout(time.Nanosecond)
			const reqID = "req-tie-deadline"
			ch := cli.sessionHandler.waitResponse(reqID, gmproto.ActionType_LIST_CONVERSATIONS)
			cli.HandleRPCMsg(cli.encodeFrame(t, frame{
				requestID: reqID,
				action:    gmproto.ActionType_LIST_CONVERSATIONS,
				account:   testAccount,
			}))
			cli.sessionHandler.responseWaitersLock.Lock()
			w := cli.sessionHandler.responseWaiters[reqID]
			cli.sessionHandler.responseWaitersLock.Unlock()
			if w != nil {
				if w.graceTimer != nil {
					w.graceTimer.Stop()
				}
				cli.sessionHandler.expirePayloadWait(reqID, w)
			}

			// Both ch (buffered ResponsePayloadError), hardTimer, and deadline ctx
			// are ready before waitForResponse enters select.
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			_, err := cli.sessionHandler.waitForResponse(ctx, reqID, ch, false)
			cancel()

			var payloadErr *ResponsePayloadError
			if !errors.As(err, &payloadErr) || !payloadErr.AccountSwitch {
				t.Fatalf("iter %d: err = %v, want *ResponsePayloadError with AccountSwitch=true", i, err)
			}
		}
	})

	t.Run("explicit_cancel_wins_over_buffered_grace_error", func(t *testing.T) {
		for i := 0; i < 100; i++ {
			cli, _ := newTestClient(t)
			cli.SetResponseHardTimeout(time.Nanosecond)
			const reqID = "req-tie-cancel"
			ch := cli.sessionHandler.waitResponse(reqID, gmproto.ActionType_LIST_CONVERSATIONS)
			cli.HandleRPCMsg(cli.encodeFrame(t, frame{
				requestID: reqID,
				action:    gmproto.ActionType_LIST_CONVERSATIONS,
				account:   testAccount,
			}))
			cli.sessionHandler.responseWaitersLock.Lock()
			w := cli.sessionHandler.responseWaiters[reqID]
			cli.sessionHandler.responseWaitersLock.Unlock()
			if w != nil {
				if w.graceTimer != nil {
					w.graceTimer.Stop()
				}
				cli.sessionHandler.expirePayloadWait(reqID, w)
			}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := cli.sessionHandler.waitForResponse(ctx, reqID, ch, false)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("iter %d: err = %v, want context.Canceled", i, err)
			}
		}
	})
}

// P1 regression: WithRelayAcceptedHook fires right after 200 OK relay POST and
// context cancellation in waitForResponse returns *PhoneWaitCanceledError.
func TestRelayAcceptedHookAndPhoneWaitCanceledError(t *testing.T) {
	cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{ContentTypePBLite}},
			Body:       io.NopCloser(bytes.NewReader([]byte("[]"))),
			Request:    req,
		}, nil
	}))
	t.Cleanup(cli.Disconnect)

	var accepted atomic.Bool
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	ctx = WithRelayAcceptedHook(ctx, func() { accepted.Store(true) })

	_, err := cli.IsBugleDefault(ctx)
	if !accepted.Load() {
		t.Fatal("WithRelayAcceptedHook did not fire after relay 200 OK")
	}
	var waitErr *PhoneWaitCanceledError
	if !errors.As(err, &waitErr) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %T (%v), want *PhoneWaitCanceledError wrapping context.DeadlineExceeded", err, err)
	}
}

// P2 regression: disconnecting while a dittoPinger ping is pending closes
// ping.ch and must NOT invoke OnRespond or emit PhoneRespondingAgain.
func TestDisconnectClosesPingWithoutCallingOnRespond(t *testing.T) {
	cli, _ := newTestClient(t)
	cli.phone.notRespondingSent = true

	var responded atomic.Bool
	cli.SetEventHandler(func(evt any) {
		if _, ok := evt.(*events.PhoneRespondingAgain); ok {
			responded.Store(true)
		}
	})

	nop := zerolog.Nop()
	stop := make(chan struct{})
	dp := &dittoPinger{
		client: cli,
		stop:   stop,
		log:    &nop,
	}
	reset := newResetter()
	ch := cli.sessionHandler.waitResponse("ping-disconnect", gmproto.ActionType_NOTIFY_DITTO_ACTIVITY)
	done := make(chan struct{})
	go func() {
		defer close(done)
		dp.WaitForResponse(pendingPing{
			id:        1,
			requestID: "ping-disconnect",
			start:     time.Now(),
			ch:        ch,
		}, time.Second, reset)
	}()

	cli.sessionHandler.cancelAllResponseWaiters()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("WaitForResponse did not exit after waiter close")
	}
	if responded.Load() {
		t.Fatal("closed ping channel falsely triggered OnRespond / PhoneRespondingAgain")
	}
	if !cli.phone.notRespondingSent {
		t.Fatal("closed ping channel cleared phone.notRespondingSent")
	}
}

// P2 regression: canceling a Gaia pairing request after relay acceptance must
// unregister its waiter rather than leaking it until Disconnect.
func TestGaiaPairingCancelUnregistersWaiter(t *testing.T) {
	cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{ContentTypePBLite}},
			Body:       io.NopCloser(bytes.NewReader([]byte("[]"))),
			Request:    req,
		}, nil
	}))
	t.Cleanup(cli.Disconnect)

	sess := &PairingSession{
		UUID:  uuid.New(),
		Start: time.Now(),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	_, err := cli.sendGaiaPairingMessage(ctx, sess, gmproto.ActionType_CREATE_GAIA_PAIRING_CLIENT_INIT, []byte("init"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sendGaiaPairingMessage() error = %v, want context.DeadlineExceeded", err)
	}
	cli.sessionHandler.responseWaitersLock.Lock()
	remaining := len(cli.sessionHandler.responseWaiters)
	cli.sessionHandler.responseWaitersLock.Unlock()
	if remaining != 0 {
		t.Fatalf("responseWaiters count after Gaia cancel = %d, want 0", remaining)
	}
}
