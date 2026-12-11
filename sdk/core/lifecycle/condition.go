package lifecycle

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ConditionDeletionHeld = "DeletionHeld"
	ReasonHeldByProducers = "HeldByProducers"
)

// DeletionHeldCondition is the DeletionHeld condition for an object whose deletion is requested and that carries
// holds, with the keys of the holds in the message. For any other object ok is false: no such condition stands. The
// condition says nothing of readiness; the readiness conditions of the object stay what they really are.
func DeletionHeldCondition(o Object, observedGeneration int64) (cond metav1.Condition, ok bool) {
	if !DeletionRequested(o) {
		return metav1.Condition{}, false
	}
	holds := Holds(o.GetFinalizers())
	if len(holds) == 0 {
		return metav1.Condition{}, false
	}
	slices.Sort(holds)
	return metav1.Condition{
		Type: ConditionDeletionHeld, Status: metav1.ConditionTrue, Reason: ReasonHeldByProducers,
		Message:            fmt.Sprintf("deletion is requested and held by %s", strings.Join(holds, ", ")),
		ObservedGeneration: observedGeneration,
	}, true
}

func SetDeletionHeld(conditions *[]metav1.Condition, o Object, observedGeneration int64) bool {
	if cond, ok := DeletionHeldCondition(o, observedGeneration); ok {
		return meta.SetStatusCondition(conditions, cond)
	}
	return meta.RemoveStatusCondition(conditions, ConditionDeletionHeld)
}
