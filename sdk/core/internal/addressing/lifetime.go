package addressing

import (
	"context"
	"errors"
	"slices"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	ReasonUnknownRecipient     = "unknown_recipient"
	ReasonRecipientUnavailable = "recipient_unavailable"
	ReasonUIDMismatch          = "uid_mismatch"
	ReasonUIDRequired          = "uid_required"
	ReasonInvalidLifetime      = "invalid_lifetime"
	ReasonInvalidLookup        = "invalid_recipient_lookup"
)

// ErrUnknownRecipient is returned by a RecipientLookup that does not know the
// resource. Any other lookup error means "unavailable".
var ErrUnknownRecipient = errors.New("egregon core: recipient is not known")

// RecipientKey identifies the addressed resource and the requested operation.
// The UID of the incoming message is deliberately not part of the key.
type RecipientKey struct {
	Workspace string
	Kind      Kind
	Namespace string
	Name      string
	Verb      string
}

// RecipientLifetime is the current lifetime of the addressed resource as known
// to the serving process. RequireUID is true when the operation must be
// addressed with a UID. Aliases are the other UIDs that address the same
// lifetime (the logical UID of a restored resource and the UID of the lifetime
// it replaced); the recipient's owner decides which there are. LogicalUID is the UID of the first lifetime of a
// resource that was restored under a new UID, which keys its history; it is empty for a resource that was not restored.
type RecipientLifetime struct {
	UID        string
	LogicalUID string
	Aliases    []string
	RequireUID bool
}

// RecipientLookup reads state the serving service already owns; it is not a
// registry, a workload binding or a Kubernetes client of core.
type RecipientLookup interface {
	CurrentRecipient(ctx context.Context, key RecipientKey) (RecipientLifetime, error)
}

// CheckLifetime compares the UID carried by the received recipient with the
// current one and its aliases: a supplied UID that is neither is ClassRejected ReasonUIDMismatch; a
// missing UID is accepted only when RequireUID is false (ReasonUIDRequired
// otherwise). ErrUnknownRecipient is ClassRejected ReasonUnknownRecipient, any
// other lookup error is ClassUnavailable ReasonRecipientUnavailable, and a
// lookup result that cannot be used (RequireUID with empty UID) is ClassProtocol
// ReasonInvalidLifetime. An empty UID means "absent"; any other UID, white space
// included, is present and compared literally. A nil lookup is ClassConfig
// ReasonInvalidLookup.
func CheckLifetime(ctx context.Context, lookup RecipientLookup, workspace string, recipient Identity, verb string) error {
	if lookup == nil {
		return failure.New(failure.StageAdmit, failure.ClassConfig, ReasonInvalidLookup)
	}
	current, err := lookup.CurrentRecipient(ctx, RecipientKey{
		Workspace: workspace,
		Kind:      recipient.Kind,
		Namespace: recipient.Namespace,
		Name:      recipient.Name,
		Verb:      verb,
	})
	if err != nil {
		if errors.Is(err, ErrUnknownRecipient) {
			return failure.Wrap(failure.StageAdmit, failure.ClassRejected, ReasonUnknownRecipient, err)
		}
		return failure.Wrap(failure.StageAdmit, failure.ClassUnavailable, ReasonRecipientUnavailable, err)
	}
	if current.RequireUID && current.UID == "" {
		return failure.New(failure.StageAdmit, failure.ClassProtocol, ReasonInvalidLifetime)
	}
	if recipient.UID == "" {
		if current.RequireUID {
			return failure.New(failure.StageAdmit, failure.ClassRejected, ReasonUIDRequired)
		}
		return nil
	}
	if recipient.UID != current.UID && !slices.Contains(current.Aliases, recipient.UID) {
		return failure.New(failure.StageAdmit, failure.ClassRejected, ReasonUIDMismatch)
	}
	return nil
}

func ValidateLookup(lookup RecipientLookup) error {
	if lookup == nil {
		return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidLookup)
	}
	return nil
}
