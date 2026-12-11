package lifecycle

import (
	"encoding/json"
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type Object interface {
	GetUID() types.UID
	GetResourceVersion() string
	GetDeletionTimestamp() *metav1.Time
	GetFinalizers() []string
	GetAnnotations() map[string]string
}

type Meta struct {
	UID             string
	ResourceVersion string
	Deleting        bool
	Finalizers      []string
	Annotations     map[string]string
}

var _ Object = Meta{}

func (m Meta) GetUID() types.UID                 { return types.UID(m.UID) }
func (m Meta) GetResourceVersion() string        { return m.ResourceVersion }
func (m Meta) GetFinalizers() []string           { return m.Finalizers }
func (m Meta) GetAnnotations() map[string]string { return m.Annotations }
func (m Meta) GetDeletionTimestamp() *metav1.Time {
	if !m.Deleting {
		return nil
	}
	return &metav1.Time{}
}

func ParseMeta(object []byte) (Meta, error) {
	var doc struct {
		Metadata *struct {
			UID               string            `json:"uid"`
			ResourceVersion   string            `json:"resourceVersion"`
			DeletionTimestamp *string           `json:"deletionTimestamp"`
			Finalizers        []string          `json:"finalizers"`
			Annotations       map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(object, &doc); err != nil {
		return Meta{}, fmt.Errorf("lifecycle: the object is not a JSON object with metadata: %w", err)
	}
	if doc.Metadata == nil {
		return Meta{}, errors.New("lifecycle: the object has no metadata")
	}
	md := doc.Metadata
	return Meta{
		UID: md.UID, ResourceVersion: md.ResourceVersion, Deleting: md.DeletionTimestamp != nil,
		Finalizers: md.Finalizers, Annotations: md.Annotations,
	}, nil
}

// DeletionRequested reports that the object has a deletionTimestamp. It is the fact of the request, which a
// held object still has, and it is what a root admission of new work checks. A nil object is not asked.
func DeletionRequested(o Object) bool { return o.GetDeletionTimestamp() != nil }

// Operational reports that the object is the object of expectedUID and its logical lifetime goes on: it has no
// deletionTimestamp, or it has one and still carries a hold finalizer. An empty expectedUID, or another UID, is
// not operational: the UID is never a wildcard.
func Operational(o Object, expectedUID string) bool {
	if expectedUID == "" || string(o.GetUID()) != expectedUID {
		return false
	}
	return OperationalMeta(o.GetDeletionTimestamp() != nil, o.GetFinalizers())
}

func OperationalMeta(deleting bool, finalizers []string) bool {
	return !deleting || Held(finalizers)
}

type HoldState int

const (
	// HoldAbsent: neither the finalizer nor the stamp. The hold was never installed on this object.
	HoldAbsent HoldState = iota
	// HoldActive: the finalizer stands.
	HoldActive
	// HoldReleased: the stamp stands and the finalizer does not, so the hold was installed and then taken off. It is
	// never restored by a reconcile or a self-heal.
	HoldReleased
)

func StateOf(o Object, h Hold) HoldState {
	if hasFinalizer(o.GetFinalizers(), h.key) {
		return HoldActive
	}
	if _, stamped := o.GetAnnotations()[h.key]; stamped {
		return HoldReleased
	}
	return HoldAbsent
}
