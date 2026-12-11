// A client of kcp that reads a customer object through the APIExport virtual workspace gets HTTP 404 both when the object does not exist (a Status with reason NotFound whose details name the group, the resource and the name asked for)
// and when the virtual workspace does not serve the resource type yet, as while kcp restarts (the plain text "404 page not found" or another 404 that names no such object).
// apierrors.IsNotFound is true for both, but the second says nothing about the object: a service that takes it for the absence of an object acts on a lie.
package kcpanswer

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Object struct {
	Group    string
	Resource string
	Name     string
	Kind     string
}

// Classify decides what the failed request op for path proves. HTTP 404 is the confirmed absence of the object only when
// body is a Status with reason NotFound and code 404 whose details name obj (group, resource plural and name). Any
// other 404 is returned as an outage error for which apierrors.IsNotFound is false; the cause is formatted, not
// wrapped, because wrapping would keep IsNotFound true. An error that is not a 404, and an absence that is proved,
// pass unchanged; a nil err is nil.
//
// The client-go call that failed must hand over the body it received: DoRaw does not decode the Status of a failed
// answer (the StatusError it returns has empty details), so the raw body returned beside the error is decoded here.
func Classify(op, path string, obj Object, body []byte, err error) error {
	if !apierrors.IsNotFound(err) {
		return err
	}
	var st metav1.Status
	if obj.Name != "" && json.Unmarshal(body, &st) == nil && st.Kind == "Status" &&
		st.Reason == metav1.StatusReasonNotFound && st.Code == http.StatusNotFound && st.Details != nil &&
		st.Details.Name == obj.Name && st.Details.Group == obj.Group && st.Details.Kind == obj.Resource {
		return err
	}
	return fmt.Errorf("kcp: %s %s: resource not served (kcp may be starting), HTTP 404 is not a NotFound answer for the object: %v", op, path, err)
}

// ClassifyClientError decides what the failed request op about obj proves, for an error that a client-go typed or dynamic
// client, or a controller-runtime client, already decoded. Classify is for raw answers (DoRaw); this is the same rule for
// the clients that decode the answer themselves.
//
// HTTP 404 is the confirmed absence of the object only when all three hold: apierrors.IsNotFound; the error has no
// cause of type metav1.CauseTypeUnexpectedServerResponse (client-go gives that cause to a 404 whose body is not a
// Status, such as the plain text "404 page not found", and fills the details of that error with the request's own
// group, resource and name, so the details alone cannot tell it from an absence); and the details name obj (group, name,
// and the resource plural, or obj.Kind when set). Any other 404 is returned as an outage error for which
// apierrors.IsNotFound is false; the cause is formatted, not wrapped. An error that is not a 404, and an absence that is
// proved, pass unchanged; a nil err is nil. A request with an empty obj.Name never proves an absence.
func ClassifyClientError(op string, obj Object, err error) error {
	if !apierrors.IsNotFound(err) {
		return err
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) && namesObject(status.Status(), obj) {
		return err
	}
	return fmt.Errorf("kcp: %s %s %q: HTTP 404 is not a NotFound answer for the object (the resource may not be served, kcp may be starting): %v",
		op, qualified(obj), obj.Name, err)
}

func namesObject(st metav1.Status, obj Object) bool {
	d := st.Details
	if obj.Name == "" || d == nil || d.Kind == "" || d.Name != obj.Name || d.Group != obj.Group {
		return false
	}
	if d.Kind != obj.Resource && (obj.Kind == "" || d.Kind != obj.Kind) {
		return false
	}
	for _, c := range d.Causes {
		if c.Type == metav1.CauseTypeUnexpectedServerResponse {
			return false
		}
	}
	return true
}

func qualified(obj Object) string {
	if obj.Group == "" {
		return obj.Resource
	}
	return obj.Resource + "." + obj.Group
}
