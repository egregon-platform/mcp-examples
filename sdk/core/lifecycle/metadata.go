package lifecycle

import "slices"

type Metadata struct {
	Finalizers  []string
	Annotations map[string]string
}

// ChildMetadata is the metadata of a CREATE of a child, so that the finalizers and stamps of all holds are in the object from its first moment: a hold put on an object
// after its CREATE can be too late for a child that its owner is already deleting.
func ChildMetadata(kind string, holds ...Hold) Metadata {
	var m Metadata
	if cleanup, ok := CleanupFinalizer(kind); ok {
		m.Finalizers = append(m.Finalizers, cleanup)
	}
	if archive, ok := ArchiveFinalizer(kind); ok {
		m.Finalizers = append(m.Finalizers, archive)
	}
	for _, h := range holds {
		if h.IsZero() {
			continue
		}
		m.Finalizers = append(m.Finalizers, h.key)
		if m.Annotations == nil {
			m.Annotations = map[string]string{}
		}
		m.Annotations[h.key] = StampValue
	}
	return m
}

type Mutable interface {
	GetFinalizers() []string
	SetFinalizers([]string)
	GetAnnotations() map[string]string
	SetAnnotations(map[string]string)
}

func (m Metadata) ApplyTo(o Mutable) {
	if len(m.Finalizers) > 0 {
		finalizers := slices.Clone(o.GetFinalizers())
		for _, f := range m.Finalizers {
			if !slices.Contains(finalizers, f) {
				finalizers = append(finalizers, f)
			}
		}
		o.SetFinalizers(finalizers)
	}
	if len(m.Annotations) > 0 {
		annotations := map[string]string{}
		for k, v := range o.GetAnnotations() {
			annotations[k] = v
		}
		for k, v := range m.Annotations {
			annotations[k] = v
		}
		o.SetAnnotations(annotations)
	}
}
