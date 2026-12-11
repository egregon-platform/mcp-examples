package telemetry

import "strings"

// PodStamp is the logical context an owning operator records on a live Pod it hosts. NamespaceUID is empty when it is not known to the operator (the policy Collector then resolves it from the central mapping).
type PodStamp struct {
	Cluster      string
	Scope        string
	Namespace    string
	NamespaceUID string
	Kind         string
	Name         string
	UID          string
}

func (s PodStamp) Annotations() map[string]string {
	out := map[string]string{}
	for key, value := range map[string]string{
		AnnotationCluster:      s.Cluster,
		AnnotationScope:        s.Scope,
		AnnotationNamespace:    s.Namespace,
		AnnotationNamespaceUID: s.NamespaceUID,
		AnnotationResourceKind: s.Kind,
		AnnotationResourceName: s.Name,
		AnnotationResourceUID:  s.UID,
	} {
		if value != "" {
			out[key] = value
		}
	}
	return out
}

func StampOf(annotations map[string]string) PodStamp {
	return PodStamp{
		Cluster:      annotations[AnnotationCluster],
		Scope:        annotations[AnnotationScope],
		Namespace:    annotations[AnnotationNamespace],
		NamespaceUID: annotations[AnnotationNamespaceUID],
		Kind:         annotations[AnnotationResourceKind],
		Name:         annotations[AnnotationResourceName],
		UID:          annotations[AnnotationResourceUID],
	}
}

func Stamped(annotations map[string]string) bool {
	for key := range annotations {
		if strings.HasPrefix(key, AnnotationPrefix) {
			return true
		}
	}
	return false
}
