package lifecycle

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

type PatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

type Patch []PatchOp

func (p Patch) Marshal() ([]byte, error) { return json.Marshal([]PatchOp(p)) }

// Guarded puts the tests of the UID and the resourceVersion of the object, as it was read, before the operations, so
// that the API server applies the patch only to that object in that version. A patch with no operations stays empty:
// there is nothing to write. An object without a UID or a resourceVersion cannot be guarded, and that is an error.
// The builders below return operations only; a writer that has its own guard (generation, owner reference) does not
// need Guarded.
func Guarded(o Object, ops Patch) (Patch, error) {
	if len(ops) == 0 {
		return nil, nil
	}
	if o.GetUID() == "" || o.GetResourceVersion() == "" {
		return nil, errors.New("lifecycle: a patch of an object needs its UID and resourceVersion as read")
	}
	guard := Patch{
		{Op: "test", Path: "/metadata/uid", Value: string(o.GetUID())},
		{Op: "test", Path: "/metadata/resourceVersion", Value: o.GetResourceVersion()},
	}
	return append(guard, ops...), nil
}

type AddOutcome int

const (
	AddInPlace AddOutcome = iota
	// AddWrite: the returned operations install the hold (finalizer with stamp, or the stamp alone beside a finalizer
	// that stands without it). They are one patch, atomic on the API server.
	AddWrite
	// AddReleased: the stamp stands and the finalizer does not. The hold was released and is not installed again.
	AddReleased
	// AddRefusedDeleting: the object is being deleted and has not this hold, and the API refuses a new finalizer on
	// such an object. The protection is impossible, which is not a success.
	AddRefusedDeleting
	AddInvalid
)

// AddHoldOps is the guarded-initialization decision for a hold on an existing object: the finalizer and the stamp are
// written together. It never adds a finalizer to an object that is being deleted, and never restores a hold whose
// stamp stands without its finalizer.
func AddHoldOps(o Object, h Hold) (Patch, AddOutcome) {
	if h.IsZero() {
		return nil, AddInvalid
	}
	switch StateOf(o, h) {
	case HoldActive:
		if _, stamped := o.GetAnnotations()[h.key]; stamped {
			return nil, AddInPlace
		}
		return Patch{stampOp(o, h)}, AddWrite
	case HoldReleased:
		return nil, AddReleased
	}
	if DeletionRequested(o) {
		return nil, AddRefusedDeleting
	}
	return Patch{finalizerAddOp(o, h), stampOp(o, h)}, AddWrite
}

// ReleaseHoldOps takes off the finalizer of the hold and only it, and keeps its stamp (writing the stamp when it was
// missing), so that the hold is not installed again. Other finalizers and stamps are kept. Empty when the finalizer
// is not on the object. It is the operation of the producer of the hold.
func ReleaseHoldOps(o Object, h Hold) Patch {
	ops := removeFinalizerOps(o, h)
	if len(ops) == 0 {
		return nil
	}
	if _, stamped := o.GetAnnotations()[h.key]; !stamped {
		ops = append(ops, stampOp(o, h))
	}
	return ops
}

// ForgetHoldOps takes off the finalizer and the stamp of the hold together, for a producer whose ownership edge to
// the object is gone: nothing then needs the hold or the memory of it. Other finalizers and stamps are kept. Empty
// when neither stands.
func ForgetHoldOps(o Object, h Hold) Patch {
	ops := removeFinalizerOps(o, h)
	if _, stamped := o.GetAnnotations()[h.key]; stamped && !h.IsZero() {
		ops = append(ops, PatchOp{Op: "remove", Path: annotationPath(h.key)})
	}
	return ops
}

func finalizerAddOp(o Object, h Hold) PatchOp {
	if len(o.GetFinalizers()) == 0 {
		return PatchOp{Op: "add", Path: "/metadata/finalizers", Value: []string{h.key}}
	}
	return PatchOp{Op: "add", Path: "/metadata/finalizers/-", Value: h.key}
}

func stampOp(o Object, h Hold) PatchOp {
	if len(o.GetAnnotations()) == 0 {
		return PatchOp{Op: "add", Path: "/metadata/annotations", Value: map[string]string{h.key: StampValue}}
	}
	return PatchOp{Op: "add", Path: annotationPath(h.key), Value: StampValue}
}

func removeFinalizerOps(o Object, h Hold) Patch {
	if h.IsZero() {
		return nil
	}
	finalizers := o.GetFinalizers()
	var ops Patch
	for i := len(finalizers) - 1; i >= 0; i-- {
		if finalizers[i] == h.key {
			path := "/metadata/finalizers/" + strconv.Itoa(i)
			ops = append(ops, PatchOp{Op: "test", Path: path, Value: h.key}, PatchOp{Op: "remove", Path: path})
		}
	}
	return ops
}

func annotationPath(key string) string {
	return "/metadata/annotations/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(key)
}

func hasFinalizer(finalizers []string, finalizer string) bool {
	for _, f := range finalizers {
		if f == finalizer {
			return true
		}
	}
	return false
}
