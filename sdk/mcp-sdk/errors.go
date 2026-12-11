package mcpsdk

import (
	"errors"

	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

// ErrInvalidConfiguration marks a configuration that can never work: an unreadable or invalid bootstrap document,
// an unusable trust or endpoint setting, an invalid Policy. Run returns it at once; waiting does not help.
// Temporary unavailability of kcp or NATS is never reported as this error: it is retried with a bounded backoff.
var ErrInvalidConfiguration = errors.New("mcpsdk: invalid configuration")

// ErrControllerLifetimeChanged is returned by Run when the McpController named by the bootstrap document has been
// deleted or recreated with another UID. This process belongs to a lifetime that no longer exists and must exit; the
// hosting operator starts a new process for the new lifetime.
var ErrControllerLifetimeChanged = errors.New("mcpsdk: the McpController lifetime of this process no longer exists")

// ErrShutdownIncomplete is returned by Run when cancellation did not release every handler within
// Policy.ShutdownTimeout: some Implementation.Invoke call ignored its context. Nothing it left unfinished was
// acknowledged.
var ErrShutdownIncomplete = errors.New("mcpsdk: shutdown timed out with handlers still running")

// ErrProgressUnavailable is returned by Call.Progress for a Call that has no reply channel: one that was not created
// by Run and was not given a sink with WithProgressSink.
var ErrProgressUnavailable = responder.ErrProgressUnavailable
