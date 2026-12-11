package lifecycle

import (
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	HoldPrefix = "hold.egregon.ai/"
	StampValue = "v1"
)

// The producers of the holds. A key names the producer and the UID of the producer, so that a hold has the lifetime of
// the producer and a new lifetime has a new key.
const (
	// ProducerMemory is the Memory controller, holding a MemoryPolicy and the queues it needs (policy UID).
	ProducerMemory = "mc"
	// ProducerQueue is the Queue controller, holding the MCP and the worker Run of a queue (queue UID).
	ProducerQueue = "queue"
	// ProducerView is the ViewController, holding the MCP of a View or ClusterView (view UID).
	ProducerView = "view"
	// ProducerRun is the Template controller, holding the outputs of a Run (Run UID).
	ProducerRun = "run"
	// ProducerAgent is the Agent controller, holding the Sandbox and the other execution dependencies of an Agent (Agent UID).
	ProducerAgent = "agent"
	// ProducerMcp is the MCP-hosting operator, holding the identity objects of a McpController (McpController UID).
	ProducerMcp = "mcp"
	// ProducerAuth is the Routes controller, holding the Secrets that a ProviderAuth or ClusterProviderAuth owns (the auth UID).
	ProducerAuth = "auth"
	// ProducerExternalClient is the external-client-controller, holding the child MCP of an ExternalClient (ExternalClient UID).
	ProducerExternalClient = "externalclient"
)

// Hold is one producer hold key, "hold.egregon.ai/<producer>-<UID>". It can be made only by NewHold or ParseHold, so
// a Hold is always a valid finalizer and annotation name, whose name part is at most 63 characters. The zero Hold is not
// a hold. Hold is comparable.
type Hold struct{ key string }

// NewHold is the hold of the producer with the UID of the producer. The producer is lower-case letters and digits
// that start with a letter (it contains no "-", so that the key can be split), and the key must be a valid qualified
// name with a name part of at most 63 characters. An empty UID is an error, never a default.
func NewHold(producer, uid string) (Hold, error) {
	if !validProducer(producer) {
		return Hold{}, fmt.Errorf("lifecycle: producer %q is not lower-case letters and digits starting with a letter", producer)
	}
	if uid == "" {
		return Hold{}, fmt.Errorf("lifecycle: the hold of producer %q needs the UID of the producer", producer)
	}
	return newHold(HoldPrefix + producer + "-" + uid)
}

func newHold(key string) (Hold, error) {
	if problems := validation.IsQualifiedName(key); len(problems) != 0 {
		return Hold{}, fmt.Errorf("lifecycle: %q is not a valid hold key: %s", key, strings.Join(problems, "; "))
	}
	return Hold{key: key}, nil
}

func validProducer(producer string) bool {
	if producer == "" || producer[0] < 'a' || producer[0] > 'z' {
		return false
	}
	for i := 0; i < len(producer); i++ {
		c := producer[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// QueueWorkKey is the one hold that makes a Queue or ClusterQueue drain: while it is on the object, its deletion waits for
// the tasks the queue accepted (the Queue-controller reads them from its own store); without it, and with no other hold,
// the deletion cancels and cleans up at once. It stands on the Queue or ClusterQueue itself, put there by the producer in
// the create request, and is never copied to the queue's children, which carry the queue's per-lifetime hold. The
// Queue-controller never adds it to a queue by itself.
const QueueWorkKey = HoldPrefix + "queue-work"

// QueueWork is the hold of QueueWorkKey. It is the one hold with no UID in its key, so it is a constant of the contract
// and not an instance of a producer lifetime.
func QueueWork() Hold { return Hold{key: QueueWorkKey} }

func ParseHold(finalizer string) (Hold, bool) {
	rest, ok := strings.CutPrefix(finalizer, HoldPrefix)
	if !ok {
		return Hold{}, false
	}
	producer, uid, ok := strings.Cut(rest, "-")
	if !ok {
		return Hold{}, false
	}
	hold, err := NewHold(producer, uid)
	if err != nil {
		return Hold{}, false
	}
	return hold, true
}

func (h Hold) String() string { return h.key }

func (h Hold) IsZero() bool { return h.key == "" }

func (h Hold) Producer() string {
	producer, _, _ := strings.Cut(strings.TrimPrefix(h.key, HoldPrefix), "-")
	return producer
}

func (h Hold) ProducerUID() string {
	_, uid, _ := strings.Cut(strings.TrimPrefix(h.key, HoldPrefix), "-")
	return uid
}

// IsHold reports whether a finalizer is in the namespace of the holds, whoever put it there. Every such finalizer
// keeps the object operational, also one that ParseHold does not recognize (a manual hold of an administrator).
func IsHold(finalizer string) bool { return strings.HasPrefix(finalizer, HoldPrefix) }

type FinalizerKind int

const (
	// OtherFinalizer is a cleanup finalizer of a controller or any finalizer the lifecycle does not know. It is
	// neither copied nor removed by the lifecycle.
	OtherFinalizer FinalizerKind = iota
	HoldFinalizer
	NativeDeletionFinalizer
)

func ClassifyFinalizer(finalizer string) FinalizerKind {
	switch {
	case IsHold(finalizer):
		return HoldFinalizer
	case finalizer == metav1.FinalizerDeleteDependents || finalizer == metav1.FinalizerOrphanDependents:
		return NativeDeletionFinalizer
	}
	return OtherFinalizer
}

func Holds(finalizers []string) []string {
	var holds []string
	for _, f := range finalizers {
		if IsHold(f) && !slices.Contains(holds, f) {
			holds = append(holds, f)
		}
	}
	return holds
}

// ForeignHolds are the hold finalizers of the list other than the own ones (the holds of the caller's own producers: one key,
// or several when the caller serves more than one lifetime).
func ForeignHolds(finalizers []string, own ...Hold) []string {
	return slices.DeleteFunc(Holds(finalizers), func(f string) bool {
		return slices.ContainsFunc(own, func(h Hold) bool { return h.key == f })
	})
}

func Held(finalizers []string) bool {
	return slices.ContainsFunc(finalizers, IsHold)
}
