package libgm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func TestResponseHardTimeoutDefaultAndOverride(t *testing.T) {
	cli := NewClient(NewAuthData(), nil, zerolog.Nop(), exhttp.ClientSettings{})
	if got := cli.ResponseHardTimeout(); got != responseHardTimeout {
		t.Fatalf("default ResponseHardTimeout() = %v, want %v", got, responseHardTimeout)
	}

	custom := 40 * time.Millisecond
	cli.SetResponseHardTimeout(custom)
	if got := cli.ResponseHardTimeout(); got != custom {
		t.Fatalf("overridden ResponseHardTimeout() = %v, want %v", got, custom)
	}

	ch := cli.sessionHandler.waitResponse("req-timeout", gmproto.ActionType_GET_CONVERSATION)
	start := time.Now()
	_, err := cli.sessionHandler.waitForResponse(context.Background(), "req-timeout", ch, false)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrPhoneNotResponding) {
		t.Fatalf("waitForResponse() error = %v, want ErrPhoneNotResponding", err)
	}
	if elapsed >= time.Second {
		t.Fatalf("waitForResponse() took %v, expected bounded by %v", elapsed, custom)
	}

	// Non-positive value resets back to upstream default.
	cli.SetResponseHardTimeout(0)
	if got := cli.ResponseHardTimeout(); got != responseHardTimeout {
		t.Fatalf("reset ResponseHardTimeout() = %v, want %v", got, responseHardTimeout)
	}
}
