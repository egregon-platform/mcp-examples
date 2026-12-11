package addressing

import (
	"google.golang.org/protobuf/reflect/protoreflect"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	ReasonEmptyAddress        = "empty_address"
	ReasonUnknownAddressCase  = "unknown_address_case"
	ReasonEmptyNamespace      = "empty_namespace"
	ReasonEmptyName           = "empty_name"
	ReasonUnexpectedNamespace = "unexpected_namespace"
)

// Identity is a decoded Address: the Kind from the oneof case plus the
// ObjectRef or ClusterObjectRef. Namespace is empty exactly for cluster-scoped
// Kinds. UID is empty when the address names the resource without a lifetime.
type Identity struct {
	Kind      Kind
	Namespace string
	Name      string
	UID       string
}

// IdentityOf decodes an Address. It fails when the address is nil, has no oneof
// case set, has a nil reference, or has a blank name (NonBlank) or, for a
// namespaced Kind, a blank namespace.
// UID may be empty. The error class is always ClassInvalid, whatever the origin
// of the address: a caller that decodes received bytes (envelope.Decode) turns
// it into ClassRejected with the same Reason; IdentityOf itself never judges
// received data. The oneof case is mapped to a Kind through the Kind table, so
// a oneof branch missing from the table is ReasonUnknownAddressCase.
func IdentityOf(a *messagingv1alpha1.Address) (Identity, error) {
	if a == nil {
		return Identity{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyAddress)
	}
	m := a.ProtoReflect()
	field := m.WhichOneof(m.Descriptor().Oneofs().ByName("resource"))
	if field == nil {
		return Identity{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyAddress)
	}
	kind, ok := KindFromOneofName(string(field.Name()))
	if !ok {
		return Identity{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	var id Identity
	switch ref := m.Get(field).Message().Interface().(type) {
	case *messagingv1alpha1.ObjectRef:
		if ref == nil {
			return Identity{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyAddress)
		}
		id = Identity{Kind: kind, Namespace: ref.GetNamespace(), Name: ref.GetName(), UID: ref.GetUid()}
	case *messagingv1alpha1.ClusterObjectRef:
		if ref == nil {
			return Identity{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyAddress)
		}
		id = Identity{Kind: kind, Name: ref.GetName(), UID: ref.GetUid()}
	default:
		return Identity{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	if err := checkResource(kind, id.Namespace, id.Name); err != nil {
		return Identity{}, err
	}
	return id, nil
}

func checkResource(kind Kind, namespace, name string) error {
	if !kind.Valid() {
		return failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	if kind.ClusterScoped() {
		if namespace != "" {
			return failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnexpectedNamespace)
		}
	} else if !NonBlank(namespace) {
		return failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyNamespace)
	}
	if !NonBlank(name) {
		return failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyName)
	}
	return nil
}

func AddressOf(id Identity) (*messagingv1alpha1.Address, error) {
	if err := checkResource(id.Kind, id.Namespace, id.Name); err != nil {
		return nil, err
	}
	out := &messagingv1alpha1.Address{}
	m := out.ProtoReflect()
	field := m.Descriptor().Oneofs().ByName("resource").Fields().ByName(protoreflect.Name(id.Kind.OneofName()))
	if field == nil {
		return nil, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	ref := m.NewField(field).Message()
	set := func(name, value string) {
		if f := ref.Descriptor().Fields().ByName(protoreflect.Name(name)); f != nil && value != "" {
			ref.Set(f, protoreflect.ValueOfString(value))
		}
	}
	set("namespace", id.Namespace)
	set("name", id.Name)
	set("uid", id.UID)
	m.Set(field, protoreflect.ValueOfMessage(ref))
	return out, nil
}
