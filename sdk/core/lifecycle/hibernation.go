package lifecycle

import (
	"fmt"
	"strings"
	"time"
)

// The hibernation contract of a TemplateRun ownership tree. The Template controller (TC) is the only writer of the
// annotations below; every participant answers the barrier through its own status block. The archive of a sleeping
// tree is not an object in kcp: it is kept in the Template controller's MongoDB and served by its hibernation API.
const (
	LifetimeOriginAnnotation  = "egregon.ai/lifetime-origin"
	RestoredFromUIDAnnotation = "egregon.ai/restored-from-uid"

	BarrierAnnotation    = "hibernation.egregon.ai/barrier"
	BarrierRunAnnotation = "hibernation.egregon.ai/run"
	// RestoreAnnotation is "<run_id>/<op_id>" on an object that the wake operation op_id of the Run run_id created in
	// place of a hibernated participant. It is guarded against forgery and still not sufficient: the owner attaches the
	// archived state only when the Template controller confirms the object's UID as the restoration of that participant.
	RestoreAnnotation = "hibernation.egregon.ai/restore"

	// RestoredAtAnnotation is the RFC 3339 time at which the wake that restored a Run ended, on every Run the wake restored. It stays
	// on the Run until the next wake overwrites it: the idleness of the Run (spec.hibernate_after) does not start before it.
	RestoredAtAnnotation = "hibernation.egregon.ai/restored-at"

	ReservedAnnotationPrefix = "hibernation.egregon.ai/"
)

type ActivityState string

const (
	ActivityIdle    ActivityState = "Idle"
	ActivityBusy    ActivityState = "Busy"
	ActivityUnknown ActivityState = "Unknown"
)

type Activity struct {
	State   ActivityState `json:"state"`
	Since   *time.Time    `json:"since,omitempty"`
	Reasons []string      `json:"reasons,omitempty"`
}

type BarrierPhase string

const (
	PhasePrepare BarrierPhase = "prepare"
	PhaseSeal    BarrierPhase = "seal"
)

type HibernationState string

const (
	HibernationReady   HibernationState = "Ready"
	HibernationBusy    HibernationState = "Busy"
	HibernationSealed  HibernationState = "Sealed"
	HibernationRefused HibernationState = "Refused"
)

type Hibernation struct {
	Operation string           `json:"operation,omitempty"`
	Phase     BarrierPhase     `json:"phase,omitempty"`
	State     HibernationState `json:"state,omitempty"`
	Reason    string           `json:"reason,omitempty"`
}

type RestorationState string

const (
	RestorationAttached       RestorationState = "Attached"
	RestorationHistoryMissing RestorationState = "HistoryMissing"
)

type Restoration struct {
	State     RestorationState `json:"state"`
	Operation string           `json:"operation"`
	Reason    string           `json:"reason,omitempty"`
}

type Barrier struct {
	Operation string
	Phase     BarrierPhase
}

func (b Barrier) String() string { return b.Operation + "/" + string(b.Phase) }

func ParseBarrier(value string) (Barrier, error) {
	operation, phase, ok := strings.Cut(value, "/")
	if !ok || operation == "" || strings.Contains(phase, "/") {
		return Barrier{}, fmt.Errorf("annotation %s: value %q is not <op_id>/<prepare|seal>", BarrierAnnotation, value)
	}
	switch BarrierPhase(phase) {
	case PhasePrepare, PhaseSeal:
		return Barrier{Operation: operation, Phase: BarrierPhase(phase)}, nil
	}
	return Barrier{}, fmt.Errorf("annotation %s: phase %q is neither %q nor %q", BarrierAnnotation, phase, PhasePrepare, PhaseSeal)
}

type Restore struct {
	RunID     string
	Operation string
}

func (r Restore) String() string { return r.RunID + "/" + r.Operation }

func ParseRestore(value string) (Restore, error) {
	runID, operation, ok := strings.Cut(value, "/")
	if !ok || runID == "" || operation == "" || strings.Contains(operation, "/") {
		return Restore{}, fmt.Errorf("annotation %s: value %q is not <run_id>/<op_id>", RestoreAnnotation, value)
	}
	return Restore{RunID: runID, Operation: operation}, nil
}

// LogicalUID is the UID of the first lifetime of the object: the lifetime-origin annotation of a restored object,
// otherwise its own metadata.uid. Durable keys use it; API references (ownerReferences, preconditions, delivery
// addresses) use the current metadata.uid.
func LogicalUID(o Object) string {
	if origin := o.GetAnnotations()[LifetimeOriginAnnotation]; origin != "" {
		return origin
	}
	return string(o.GetUID())
}

// ReservedAnnotation reports whether the annotation key belongs to the hibernation contract, which no one but the Template
// controller may add, change or remove on an object: the keys under ReservedAnnotationPrefix, LifetimeOriginAnnotation and
// RestoredFromUIDAnnotation.
func ReservedAnnotation(key string) bool {
	switch key {
	case LifetimeOriginAnnotation, RestoredFromUIDAnnotation:
		return true
	}
	return strings.HasPrefix(key, ReservedAnnotationPrefix)
}

// LifetimeAliases are the UIDs, besides its own metadata.uid, that still address the lifetime of a restored object:
// the logical UID (for as long as the logical lifetime lives) and the UID of the lifetime it replaced (until the next
// hibernation overwrites it). An object that was never restored has none.
func LifetimeAliases(o Object) []string {
	annotations := o.GetAnnotations()
	var aliases []string
	for _, key := range []string{LifetimeOriginAnnotation, RestoredFromUIDAnnotation} {
		if uid := annotations[key]; uid != "" && uid != string(o.GetUID()) {
			aliases = append(aliases, uid)
		}
	}
	return aliases
}
