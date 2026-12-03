package libgm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	neturl "net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"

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

// P1 regression: HTTP 401 headers followed by a stalled/truncated body must
// still expose events.HTTPError with StatusCode 401 so credential repair fires.
func TestStalled401BodyRetainsHTTPErrorStatus(t *testing.T) {
	cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusUnauthorized,
			Status:     "401 Unauthorized",
			Header:     http.Header{"Content-Type": []string{"text/plain"}},
			Body:       &errReader{data: []byte("SESSION"), err: io.ErrUnexpectedEOF},
			Request:    req,
		}, nil
	}))
	t.Cleanup(cli.Disconnect)

	_, err := cli.IsBugleDefault(context.Background())
	if err == nil {
		t.Fatal("IsBugleDefault unexpectedly succeeded")
	}
	var httpErr events.HTTPError
	if !errors.As(err, &httpErr) || httpErr.Resp == nil || httpErr.Resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("err = %v, want events.HTTPError with 401 status retained alongside body read error", err)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want underlying io.ErrUnexpectedEOF preserved", err)
	}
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
