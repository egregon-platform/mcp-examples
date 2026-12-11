// Package lifecycle owns the hold contract that every Egregon controller shares.
//
// A hold is a finalizer in the namespace "hold.egregon.ai/" that says "this object is still needed by a working consumer, do not begin its teardown".
// It differs from a cleanup finalizer, which belongs to the controller of the kind. A hold has the lifetime of its producer, so its name carries the
// producer and the UID of the producer ("hold.egregon.ai/run-<runUID>"), and the producer takes off only its own key. A hold never authorizes a caller
// and never proves ownership.
//
// The stamp is an annotation with the same key and the value "v1", written together with the finalizer; its presence without the finalizer means that
// the hold was released and must not be restored.
package lifecycle
