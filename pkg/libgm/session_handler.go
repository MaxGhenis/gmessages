package libgm

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"golang.org/x/exp/slices"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// ErrPhoneNotResponding is returned when the phone doesn't respond to a request within responseHardTimeout.
// The request was already accepted by the server, so the phone may still process it if it comes back online.
var ErrPhoneNotResponding = errors.New("phone did not respond to request")

// ErrConnectionClosed is returned for requests that were still waiting for a response when the client was disconnected.
var ErrConnectionClosed = errors.New("client disconnected before response was received")

// PhoneWaitCanceledError indicates that a request's context expired or was
// canceled while waiting for the phone to answer AFTER Google's relay accepted
// the HTTP POST (200 OK). Callers can inspect errors.As(err, new(*PhoneWaitCanceledError))
// to distinguish post-relay phone waits from HTTP relay errors while preserving
// errors.Is checks against context.DeadlineExceeded / context.Canceled.
type PhoneWaitCanceledError struct {
	Err error
}

func (e *PhoneWaitCanceledError) Error() string {
	return fmt.Sprintf("phone response wait ended: %v", e.Err)
}

func (e *PhoneWaitCanceledError) Unwrap() error {
	return e.Err
}

type relayAcceptedHookKey struct{}

// WithRelayAcceptedHook attaches a callback to ctx that is invoked once
// Google's relay HTTP POST returns 200 OK, right before waitForResponse starts.
func WithRelayAcceptedHook(ctx context.Context, fn func()) context.Context {
	if ctx == nil || fn == nil {
		return ctx
	}
	return context.WithValue(ctx, relayAcceptedHookKey{}, fn)
}

func notifyRelayAccepted(ctx context.Context) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(relayAcceptedHookKey{}).(func()); ok && fn != nil {
		fn()
	}
}

// pingShortCircuitTimeout is how long to wait for a response before poking the ditto pinger
// (which will send a PhoneNotResponding event if its ping doesn't get a response quickly either).
const pingShortCircuitTimeout = 5 * time.Second

// responseHardTimeout is how long to wait for the phone to respond to a request before giving up.
const responseHardTimeout = 60 * time.Second

// maxQueuedAcks caps how many message acks are kept queued for retry when ack requests fail,
// so the queue can't grow unboundedly if the server is unreachable for a long time.
const maxQueuedAcks = 1024

// ackUnauthorizedGrace is how long acks must keep failing with HTTP 401 before
// AuthExpired is sent. Failed acks are retried every 5 seconds, so the second
// periodic attempt is normally the first one past it.
const ackUnauthorizedGrace = 4 * time.Second

type SessionHandler struct {
	client *Client

	responseWaiters     map[string]*responseWaiter
	responseWaitersLock sync.Mutex
	payloadGrace        atomic.Int64 // time.Duration; 0 = DefaultResponsePayloadGrace
	hardTimeout         atomic.Int64 // time.Duration; 0 = responseHardTimeout

	ackMapLock sync.Mutex
	ackMap     []string
	ackTicker  *time.Ticker
	ackStop    chan struct{}
	// ackUnauthorizedSince is when the current run of ack 401s started, or zero.
	// Guarded by ackMapLock.
	ackUnauthorizedSince time.Time

	sessionID string
}

func (s *SessionHandler) ResetSessionID() {
	if s != nil {
		s.sessionID = uuid.NewString()
	}
}

func (s *SessionHandler) sendMessageNoResponse(ctx context.Context, params SendMessageParams) error {
	requestID, payload, err := s.buildMessage(params)
	if err != nil {
		return err
	}

	url := util.SendMessageURL
	if s.client.AuthData.HasCookies() {
		url = util.SendMessageURLGoogle
	}
	s.client.Logger.Debug().
		Stringer("message_action", params.Action).
		Str("message_id", requestID).
		Msg("Sending request to phone (not expecting response)")
	_, err = typedRelayHTTPResponse[*gmproto.OutgoingRPCResponse](
		s.client.makeProtobufHTTPRequestContext(ctx, url, payload, ContentTypePBLite, false),
	)
	return err
}

func (s *SessionHandler) sendAsyncMessageWithID(ctx context.Context, params SendMessageParams) (chan *IncomingRPCMessage, string, error) {
	requestID, payload, err := s.buildMessage(params)
	if err != nil {
		return nil, "", err
	}

	ch := s.waitResponse(requestID, params.Action)
	url := util.SendMessageURL
	if s.client.AuthData.HasCookies() {
		url = util.SendMessageURLGoogle
	}
	s.client.Logger.Debug().
		Stringer("message_action", params.Action).
		Str("message_id", requestID).
		Msg("Sending request to phone")
	_, err = typedRelayHTTPResponse[*gmproto.OutgoingRPCResponse](
		s.client.makeProtobufHTTPRequestContext(ctx, url, payload, ContentTypePBLite, false),
	)
	if err != nil {
		s.cancelResponse(requestID, ch)
		return nil, "", err
	}
	return ch, requestID, nil
}

func typedResponse[T proto.Message](resp *IncomingRPCMessage, err error) (casted T, retErr error) {
	if err != nil {
		retErr = err
		return
	}
	if resp == nil {
		retErr = fmt.Errorf("no response received")
		return
	}
	if resp.payloadErr != nil {
		retErr = resp.payloadErr
		return
	}
	var ok bool
	casted, ok = resp.DecryptedMessage.(T)
	if !ok {
		retErr = fmt.Errorf("unexpected response type %T for %s, expected %T", resp.DecryptedMessage, resp.GetResponseID(), casted)
	}
	return
}

func (s *SessionHandler) waitResponse(requestID string, action gmproto.ActionType) chan *IncomingRPCMessage {
	ch := make(chan *IncomingRPCMessage, 1)
	s.responseWaitersLock.Lock()
	if prev, ok := s.responseWaiters[requestID]; ok {
		if prev.graceTimer != nil {
			prev.graceTimer.Stop()
		}
		close(prev.ch)
	}
	s.responseWaiters[requestID] = &responseWaiter{ch: ch, action: action, sentAt: time.Now()}
	s.responseWaitersLock.Unlock()
	return ch
}

func (s *SessionHandler) cancelResponse(requestID string, ch chan *IncomingRPCMessage) {
	s.responseWaitersLock.Lock()
	defer s.responseWaitersLock.Unlock()
	// Only close the channel if the response hasn't been claimed yet: receiveResponse
	// (or expirePayloadWait) removes the waiter from the map (under the lock) before
	// sending to the channel, so closing an already-claimed channel here could panic
	// that send.
	w, ok := s.responseWaiters[requestID]
	if !ok || w.ch != ch {
		return
	}
	if w.graceTimer != nil {
		w.graceTimer.Stop()
	}
	delete(s.responseWaiters, requestID)
	close(w.ch)
}

func (s *SessionHandler) cancelResponseForTimeout(requestID string, ch chan *IncomingRPCMessage) (*ResponsePayloadError, bool) {
	s.responseWaitersLock.Lock()
	defer s.responseWaitersLock.Unlock()
	w, ok := s.responseWaiters[requestID]
	if !ok || w.ch != ch {
		return nil, false
	}
	if w.graceTimer != nil {
		w.graceTimer.Stop()
	}
	delete(s.responseWaiters, requestID)
	var payloadErr *ResponsePayloadError
	if w.skipped > 0 {
		payloadErr = w.payloadError()
	}
	close(w.ch)
	return payloadErr, true
}

func (s *SessionHandler) cancelAllResponseWaiters() {
	s.responseWaitersLock.Lock()
	defer s.responseWaitersLock.Unlock()
	for requestID, w := range s.responseWaiters {
		if w.graceTimer != nil {
			w.graceTimer.Stop()
		}
		delete(s.responseWaiters, requestID)
		close(w.ch)
	}
}

func (s *SessionHandler) receiveResponse(msg *IncomingRPCMessage) bool {
	if msg.Message == nil {
		return false
	}
	requestID := msg.Message.SessionID
	if s.client.AuthData.HasCookies() {
		switch msg.Message.Action {
		case gmproto.ActionType_CREATE_GAIA_PAIRING_CLIENT_INIT, gmproto.ActionType_CREATE_GAIA_PAIRING_CLIENT_FINISHED:
		default:
			// Very hacky way to ignore weird messages that come before real responses
			// TODO figure out how to properly handle these
			if msg.Message.UnencryptedData != nil && msg.Message.EncryptedData == nil {
				s.responseWaitersLock.Lock()
				w, pending := s.responseWaiters[requestID]
				s.responseWaitersLock.Unlock()
				if pending {
					s.client.Logger.Debug().
						Str("request_message_id", requestID).
						Str("response_message_id", msg.ResponseID).
						Stringer("request_action", w.action).
						Dur("elapsed", time.Since(w.sentAt)).
						Object("frame", msg.Shape).
						Msg("Ignoring unencrypted intermediate frame for pending request")
				}
				return false
			}
		}
	}
	s.responseWaitersLock.Lock()
	w, ok := s.responseWaiters[requestID]
	if !ok {
		s.responseWaitersLock.Unlock()
		if msg.Message.Action != gmproto.ActionType_GET_UPDATES {
			// A response nobody is waiting for: a late answer after its request
			// already completed (or failed), or a duplicate.
			s.client.Logger.Info().
				Str("request_message_id", requestID).
				Str("response_message_id", msg.ResponseID).
				Object("frame", msg.Shape).
				Msg("Received response with no pending request")
		}
		return false
	}
	if rejectsPayloadless(w.action, msg.Shape) || (w.skipped > 0 && !msg.Shape.HasPayload) {
		// The phone answered, but without the encrypted payload that carries
		// the requested data. Once a payload-less frame (such as a field-11
		// account container) has been rejected for this request, require an
		// encrypted payload (field 8) so a follow-up bare header cannot claim
		// the waiter as an empty success before the real page arrives.
		w.skipped++
		w.lastSkipped = msg.Shape
		w.accountSwitch = w.accountSwitch || msg.Shape.AccountSwitch
		if w.graceTimer == nil {
			w.graceTimer = time.AfterFunc(s.responsePayloadGrace(), func() {
				s.expirePayloadWait(requestID, w)
			})
		}
		skipped := w.skipped
		action := w.action
		sentAt := w.sentAt
		s.responseWaitersLock.Unlock()
		s.client.Logger.Warn().
			Str("request_message_id", requestID).
			Str("response_message_id", msg.ResponseID).
			Stringer("request_action", action).
			Int("payloadless_frames", skipped).
			Dur("elapsed", time.Since(sentAt)).
			Object("frame", msg.Shape).
			Msg("Phone answered a pending request without a response payload; waiting for the real response")
		return true
	}
	delete(s.responseWaiters, requestID)
	if w.graceTimer != nil {
		w.graceTimer.Stop()
	}
	// Deliver to the 1-buffered waiter channel before unlocking or invoking
	// callbacks so a slow callback cannot block timeout/disconnect cleanup.
	w.ch <- msg
	action := w.action
	sentAt := w.sentAt
	skipped := w.skipped
	s.responseWaitersLock.Unlock()
	// Ditto activity is handled by the pinger directly
	if msg.Message.Action != gmproto.ActionType_NOTIFY_DITTO_ACTIVITY {
		s.client.onPhoneActivity("request response")
	}
	if msg.Shape.HasPayload && msg.Shape.ContentFree() && payloadRequired[action] &&
		msg.DecryptedMessage != nil && msg.DecryptedMessage.ProtoReflect().Descriptor().Fields().Len() > 0 {
		// Legitimate for an empty folder, but worth seeing when a pull
		// unexpectedly comes back empty. Shape only: never payload bytes.
		s.client.Logger.Info().
			Str("request_message_id", requestID).
			Stringer("request_action", action).
			Dur("elapsed", time.Since(sentAt)).
			Object("frame", msg.Shape).
			Msg("Response payload decoded to no known fields")
	}
	evt := s.client.Logger.Debug().
		Str("request_message_id", requestID).
		Str("response_message_id", msg.ResponseID).
		Stringer("request_action", action).
		Dur("elapsed", time.Since(sentAt)).
		Int("payloadless_frames_before", skipped).
		Object("frame", msg.Shape)
	if s.client.Logger.GetLevel() == zerolog.TraceLevel {
		if msg.DecryptedData != nil {
			evt.Str("data", base64.StdEncoding.EncodeToString(msg.DecryptedData))
		}
	}
	evt.Msg("Received response")
	return true
}

func (s *SessionHandler) sendMessageWithParams(ctx context.Context, params SendMessageParams) (*IncomingRPCMessage, error) {
	ch, requestID, err := s.sendAsyncMessageWithID(ctx, params)
	if err != nil {
		return nil, err
	}
	notifyRelayAccepted(ctx)
	return s.waitForResponse(ctx, requestID, ch, params.UserInitiated)
}

func (s *SessionHandler) effectiveHardTimeout() time.Duration {
	if s != nil {
		if d := time.Duration(s.hardTimeout.Load()); d > 0 {
			return d
		}
	}
	return responseHardTimeout
}

func resolveWaitResult(ctx context.Context, resp *IncomingRPCMessage, ok bool) (*IncomingRPCMessage, error) {
	explicitCancel := errors.Is(ctx.Err(), context.Canceled)
	if !ok {
		if explicitCancel || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, &PhoneWaitCanceledError{Err: ctx.Err()}
		}
		return nil, ErrConnectionClosed
	}
	if resp != nil && resp.payloadErr != nil {
		if explicitCancel {
			return nil, &PhoneWaitCanceledError{Err: ctx.Err()}
		}
		return nil, resp.payloadErr
	}
	return resp, nil
}

func (s *SessionHandler) waitForResponse(ctx context.Context, requestID string, ch chan *IncomingRPCMessage, userInitiated bool) (*IncomingRPCMessage, error) {
	timeout := s.effectiveHardTimeout()
	hardTimer := time.NewTimer(timeout)
	defer hardTimer.Stop()

	// Only short-circuit requests made by the user, no need to timeout faster for background reqs
	var shortCircuit <-chan time.Time
	if userInitiated {
		shortCircuitTimer := time.NewTimer(pingShortCircuitTimeout)
		defer shortCircuitTimer.Stop()
		shortCircuit = shortCircuitTimer.C
	}

	for {
		select {
		case resp, ok := <-ch:
			return resolveWaitResult(ctx, resp, ok)
		case <-ctx.Done():
			payloadErr, claimed := s.cancelResponseForTimeout(requestID, ch)
			if !claimed {
				select {
				case resp, ok := <-ch:
					return resolveWaitResult(ctx, resp, ok)
				default:
				}
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && payloadErr != nil {
				return nil, payloadErr
			}
			return nil, &PhoneWaitCanceledError{Err: ctx.Err()}
		case <-shortCircuit:
			// Notify the pinger in order to trigger an event that the phone isn't responding,
			// unless the phone already answered this request without a payload.
			if !s.answeredWithoutPayload(requestID) {
				select {
				case s.client.pingShortCircuit <- struct{}{}:
				default:
				}
			}
			// A nil channel blocks forever, so this only ever fires once per request.
			shortCircuit = nil
		case <-hardTimer.C:
			payloadErr, claimed := s.cancelResponseForTimeout(requestID, ch)
			if !claimed {
				// A claimed waiter already placed its response or close onto
				// the 1-buffered channel under responseWaitersLock; drain
				// non-blockingly first so a simultaneously ready ctx.Done()
				// cannot discard a buffered ResponsePayloadError.
				select {
				case resp, ok := <-ch:
					return resolveWaitResult(ctx, resp, ok)
				default:
				}
				select {
				case resp, ok := <-ch:
					return resolveWaitResult(ctx, resp, ok)
				case <-ctx.Done():
					return nil, &PhoneWaitCanceledError{Err: ctx.Err()}
				}
			}
			if payloadErr != nil {
				if errors.Is(ctx.Err(), context.Canceled) {
					return nil, &PhoneWaitCanceledError{Err: ctx.Err()}
				}
				return nil, payloadErr
			}
			return nil, fmt.Errorf("%w in %s", ErrPhoneNotResponding, timeout)
		}
	}
}

func (s *SessionHandler) sendMessage(ctx context.Context, actionType gmproto.ActionType, encryptedData proto.Message) (*IncomingRPCMessage, error) {
	return s.sendMessageWithParams(ctx, SendMessageParams{
		Action: actionType,
		Data:   encryptedData,
	})
}

func (s *SessionHandler) sendUserMessage(ctx context.Context, actionType gmproto.ActionType, encryptedData proto.Message) (*IncomingRPCMessage, error) {
	return s.sendMessageWithParams(ctx, SendMessageParams{
		Action:        actionType,
		Data:          encryptedData,
		UserInitiated: true,
	})
}

type SendMessageParams struct {
	Action gmproto.ActionType
	Data   proto.Message

	RequestID   string
	OmitTTL     bool
	CustomTTL   int64
	DontEncrypt bool
	MessageType gmproto.MessageType

	UserInitiated bool
}

func (s *SessionHandler) buildMessage(params SendMessageParams) (string, proto.Message, error) {
	if s == nil {
		return "", nil, ErrClientIsNil
	}
	var err error
	sessionID := s.client.sessionHandler.sessionID

	requestID := params.RequestID
	if requestID == "" {
		requestID = uuid.NewString()
	}

	if params.MessageType == 0 {
		params.MessageType = gmproto.MessageType_BUGLE_MESSAGE
	}

	message := &gmproto.OutgoingRPCMessage{
		Mobile: s.client.AuthData.Mobile,
		Data: &gmproto.OutgoingRPCMessage_Data{
			RequestID:  requestID,
			BugleRoute: gmproto.BugleRoute_DataEvent,
			MessageTypeData: &gmproto.OutgoingRPCMessage_Data_Type{
				EmptyArr:    &gmproto.EmptyArr{},
				MessageType: params.MessageType,
			},
		},
		Auth: &gmproto.OutgoingRPCMessage_Auth{
			RequestID:        requestID,
			TachyonAuthToken: s.client.AuthData.TachyonAuthToken,
			ConfigVersion:    util.ConfigMessage,
		},
		DestRegistrationIDs: []string{},
	}
	if s.client.AuthData != nil && s.client.AuthData.DestRegID != uuid.Nil {
		message.DestRegistrationIDs = append(message.DestRegistrationIDs, s.client.AuthData.DestRegID.String())
	}
	if params.CustomTTL != 0 {
		message.TTL = params.CustomTTL
	} else if !params.OmitTTL {
		message.TTL = s.client.AuthData.TachyonTTL
	}
	var encryptedData, unencryptedData []byte
	if params.Data != nil {
		var serializedData []byte
		serializedData, err = proto.Marshal(params.Data)
		if err != nil {
			return "", nil, err
		}
		if params.DontEncrypt {
			unencryptedData = serializedData
		} else {
			encryptedData, err = s.client.AuthData.RequestCrypto.Encrypt(serializedData)
			if err != nil {
				return "", nil, err
			}
		}
	}
	message.Data.MessageData, err = proto.Marshal(&gmproto.OutgoingRPCData{
		RequestID:            requestID,
		Action:               params.Action,
		UnencryptedProtoData: unencryptedData,
		EncryptedProtoData:   encryptedData,
		SessionID:            sessionID,
	})
	if err != nil {
		return "", nil, err
	}

	return requestID, message, err
}

func (s *SessionHandler) queueMessageAck(messageID string) {
	s.ackMapLock.Lock()
	defer s.ackMapLock.Unlock()
	if !slices.Contains(s.ackMap, messageID) {
		s.ackMap = append(s.ackMap, messageID)
		s.client.Logger.Trace().Any("message_id", messageID).Msg("Queued ack for message")
	} else {
		s.client.Logger.Trace().Any("message_id", messageID).Msg("Ack for message was already queued")
	}
}

func (s *SessionHandler) startAckInterval() {
	s.ackMapLock.Lock()
	defer s.ackMapLock.Unlock()
	if s.ackTicker != nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	stop := make(chan struct{})
	s.ackTicker = ticker
	s.ackStop = stop
	// A 401 from before a disconnect says nothing about the cookies in use now.
	s.ackUnauthorizedSince = time.Time{}
	go func() {
		for {
			select {
			case <-ticker.C:
				s.sendAckRequest()
			case <-stop:
				return
			}
		}
	}()
}

func (s *SessionHandler) stopAckInterval() {
	s.ackMapLock.Lock()
	defer s.ackMapLock.Unlock()
	if s.ackTicker == nil {
		return
	}
	s.ackTicker.Stop()
	close(s.ackStop)
	s.ackTicker = nil
	s.ackStop = nil
}

func (s *SessionHandler) sendAckRequest() {
	if s == nil {
		return
	}
	s.ackMapLock.Lock()
	dataToAck := s.ackMap
	s.ackMap = nil
	s.ackMapLock.Unlock()
	if len(dataToAck) == 0 {
		return
	}
	ackMessages := make([]*gmproto.AckMessageRequest_Message, len(dataToAck))
	for i, reqID := range dataToAck {
		ackMessages[i] = &gmproto.AckMessageRequest_Message{
			RequestID: reqID,
			Device:    s.client.AuthData.Browser,
		}
	}
	payload := &gmproto.AckMessageRequest{
		AuthData: &gmproto.AuthMessage{
			RequestID:        uuid.NewString(),
			TachyonAuthToken: s.client.AuthData.TachyonAuthToken,
			Network:          s.client.AuthData.AuthNetwork(),
			ConfigVersion:    util.ConfigMessage,
		},
		EmptyArr: &gmproto.EmptyArr{},
		Acks:     ackMessages,
	}
	url := util.AckMessagesURL
	if s.client.AuthData.HasCookies() {
		url = util.AckMessagesURLGoogle
	}
	_, err := typedRelayHTTPResponse[*gmproto.OutgoingRPCResponse](
		s.client.makeProtobufHTTPRequest(url, payload, ContentTypePBLite),
	)
	if err != nil {
		// Unacked messages may stall event delivery, so re-queue them to retry on the next tick.
		s.ackMapLock.Lock()
		if len(dataToAck)+len(s.ackMap) <= maxQueuedAcks {
			s.ackMap = append(dataToAck, s.ackMap...)
			s.client.Logger.Err(err).Strs("message_ids", dataToAck).Msg("Failed to send acks, re-queued for retry")
		} else {
			s.client.Logger.Err(err).Strs("message_ids", dataToAck).Msg("Failed to send acks, dropping as retry queue is full")
		}
		s.ackMapLock.Unlock()
	} else {
		s.client.Logger.Trace().Strs("message_ids", dataToAck).Msg("Sent acks")
	}
	s.noteAckResult(err)
}

// noteAckResult sends AuthExpired once acks have failed with HTTP 401 for
// ackUnauthorizedGrace. Acks are also sent outside the periodic loop, so this
// goes by time rather than by the number of failures. Any other result starts
// over.
func (s *SessionHandler) noteAckResult(err error) {
	var httpErr events.HTTPError
	unauthorized := errors.As(err, &httpErr) && httpErr.Resp != nil && httpErr.Resp.StatusCode == http.StatusUnauthorized
	s.ackMapLock.Lock()
	expired := false
	if !unauthorized {
		s.ackUnauthorizedSince = time.Time{}
	} else if s.ackUnauthorizedSince.IsZero() {
		s.ackUnauthorizedSince = time.Now()
	} else {
		expired = time.Since(s.ackUnauthorizedSince) >= ackUnauthorizedGrace
	}
	s.ackMapLock.Unlock()
	if expired {
		s.client.triggerEvent(&events.AuthExpired{Error: err})
	}
}
