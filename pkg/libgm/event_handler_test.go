package libgm

import (
	"io"
	"net/http"
	"slices"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func newAckOrderClient(t *testing.T, order *[]string, status int) *Client {
	t.Helper()
	cli := newHTTPStubClient(testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		var ack gmproto.AckMessageRequest
		if err := decodeProtoResp(body, req.Header.Get("Content-Type"), &ack); err != nil {
			t.Fatalf("decode ack: %v", err)
		}
		for _, msg := range ack.Acks {
			*order = append(*order, "ack "+msg.RequestID)
		}
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": {ContentTypeProtobuf}},
			Body:       http.NoBody,
			Request:    req,
		}, nil
	}))
	t.Cleanup(cli.Disconnect)
	return cli
}

func TestGaiaLoggedOutBeforeAck(t *testing.T) {
	var order []string
	cli := newAckOrderClient(t, &order, http.StatusUnauthorized)
	logout := cli.encodeFrame(t, frame{
		requestID: "logout", action: gmproto.ActionType_GET_UPDATES, unencrypted: hackyLoggedOutBytes,
	})
	cli.SetEventHandler(func(evt any) {
		if _, ok := evt.(*events.GaiaLoggedOut); !ok {
			t.Fatalf("unexpected event %T", evt)
		}
		if slices.Contains(cli.sessionHandler.ackMap, logout.ResponseID) {
			t.Errorf("ack for %s already queued during logout", logout.ResponseID)
		}
		order = append(order, "logout")
	})

	cli.HandleRPCMsg(logout)
	if want := []string{"logout", "ack " + logout.ResponseID}; !slices.Equal(order, want) {
		t.Fatalf("order = %q, want %q", order, want)
	}
}

func TestNormalDataAckQueuedBeforeRouting(t *testing.T) {
	var order []string
	cli := newAckOrderClient(t, &order, http.StatusOK)
	// A decrypted update is still a normal frame even if it carries the logout marker.
	update := cli.encodeFrame(t, frame{
		requestID: "settings", action: gmproto.ActionType_GET_UPDATES, unencrypted: hackyLoggedOutBytes,
		payload: &gmproto.UpdateEvents{
			Event: &gmproto.UpdateEvents_SettingsEvent{SettingsEvent: &gmproto.Settings{}},
		},
	})
	logout := cli.encodeFrame(t, frame{
		requestID: "logout", action: gmproto.ActionType_GET_UPDATES, unencrypted: hackyLoggedOutBytes,
	})
	cli.SetEventHandler(func(evt any) {
		switch evt.(type) {
		case *gmproto.Settings:
			if !slices.Contains(cli.sessionHandler.ackMap, update.ResponseID) {
				t.Errorf("ack for %s missing during settings callback", update.ResponseID)
			}
			order = append(order, "settings")
		case *events.GaiaLoggedOut:
			// Simulate a periodic tick during logout. Only the earlier update is eligible.
			order = append(order, "logout start")
			cli.sessionHandler.sendAckRequest()
			order = append(order, "logout end")
		default:
			t.Fatalf("unexpected event %T", evt)
		}
	})

	cli.HandleRPCMsg(update)
	cli.HandleRPCMsg(logout)
	want := []string{"settings", "logout start", "ack " + update.ResponseID, "logout end", "ack " + logout.ResponseID}
	if !slices.Equal(order, want) {
		t.Fatalf("order = %q, want %q", order, want)
	}
}
