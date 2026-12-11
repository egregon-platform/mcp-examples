// AuthServer proves the environment before it signs the sender, so a verified sender Address of one of these kinds is the calling environment; the proof itself (and every authorization rule) stays in AuthServer.
package environment

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/zefir01/ai-platform/services/egregon/core/agentprincipal"
	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
)

type Kind string

const (
	KindSandbox         Kind = "Sandbox"
	KindExternalSandbox Kind = "ExternalSandbox"
)

var GroupVersion = schema.GroupVersion{Group: "egregon.ai", Version: "v1alpha1"}

func (k Kind) GroupVersionKind() schema.GroupVersionKind { return GroupVersion.WithKind(string(k)) }

func (k Kind) Resource() string {
	if k == KindExternalSandbox {
		return "externalsandboxes"
	}
	return "sandboxes"
}

type Ref struct {
	Kind      Kind
	Namespace string
	Name      string
	UID       string
}

func (r Ref) Complete() bool {
	return (r.Kind == KindSandbox || r.Kind == KindExternalSandbox) && r.Namespace != "" && r.Name != "" && r.UID != ""
}

func (r Ref) Address() *messagingv1alpha1.Address {
	ref := &messagingv1alpha1.ObjectRef{Namespace: r.Namespace, Name: r.Name, Uid: r.UID}
	if r.Kind == KindExternalSandbox {
		return &messagingv1alpha1.Address{Resource: &messagingv1alpha1.Address_ExternalSandbox{ExternalSandbox: ref}}
	}
	return &messagingv1alpha1.Address{Resource: &messagingv1alpha1.Address_Sandbox{Sandbox: ref}}
}

func FromAddress(a *messagingv1alpha1.Address) (Ref, bool) {
	var r Ref
	switch {
	case a.GetSandbox() != nil:
		o := a.GetSandbox()
		r = Ref{Kind: KindSandbox, Namespace: o.GetNamespace(), Name: o.GetName(), UID: o.GetUid()}
	case a.GetExternalSandbox() != nil:
		o := a.GetExternalSandbox()
		r = Ref{Kind: KindExternalSandbox, Namespace: o.GetNamespace(), Name: o.GetName(), UID: o.GetUid()}
	default:
		return Ref{}, false
	}
	return r, r.Complete()
}

func SenderOf(env *messagingv1alpha1.Envelope) (Ref, bool) { return FromAddress(env.GetSender()) }

func RecipientOf(env *messagingv1alpha1.Envelope) (Ref, bool) { return FromAddress(env.GetRecipient()) }

type Owner struct {
	Kind agentprincipal.Kind
	Name string
	UID  string
}

// OwnerWithoutActor says whether the owner of an environment of this kind may be chosen without an actor: only an
// ExternalSandbox, which keeps its single-agent contract. The owner of an ordinary Sandbox is never chosen by counting its
// ownerReferences, whatever their number: a command from it names its member (the Actor), or it has no determined caller.
func (k Kind) OwnerWithoutActor() bool { return k == KindExternalSandbox }

func OwnerOf(refs []metav1.OwnerReference) (Owner, error) {
	var owners []Owner
	for _, ref := range refs {
		if ref.APIVersion != GroupVersion.String() {
			continue
		}
		if kind := agentprincipal.Kind(ref.Kind); kind == agentprincipal.KindAgent || kind == agentprincipal.KindClusterAgent {
			owners = append(owners, Owner{Kind: kind, Name: ref.Name, UID: string(ref.UID)})
		}
	}
	switch {
	case len(owners) == 0:
		return Owner{}, fmt.Errorf("environment: no Agent or ClusterAgent owner")
	case len(owners) > 1:
		return Owner{}, fmt.Errorf("environment: %d Agent or ClusterAgent owners, want exactly one", len(owners))
	case owners[0].Name == "" || owners[0].UID == "":
		return Owner{}, fmt.Errorf("environment: incomplete Agent owner reference")
	}
	return owners[0], nil
}

// Actor is the exact Agent or ClusterAgent on whose behalf an environment sent a command. AuthServer sets it in the
// operation JWT only from the member credential it authenticated behind a Sandbox sender; an ExternalSandbox has none; the
// caller of AuthServer never supplies it. Namespace is the Agent's namespace and empty for a
// ClusterAgent.
type Actor struct {
	Kind      agentprincipal.Kind
	Namespace string
	Name      string
	UID       string
}

func (a Actor) Complete() bool {
	if a.Name == "" || a.UID == "" {
		return false
	}
	switch a.Kind {
	case agentprincipal.KindAgent:
		return a.Namespace != ""
	case agentprincipal.KindClusterAgent:
		return a.Namespace == ""
	}
	return false
}

func OptionalActor(actor Actor, ok bool) *Actor {
	if !ok {
		return nil
	}
	return &actor
}

// OwnerFor is the Agent-family owner of a live environment object of the given kind that a command was sent for. With an
// actor (an ordinary Sandbox only) it is exactly the owner reference of that kind, name and UID; an environment that does not
// name the actor as an owner is an error and no other owner is chosen. Without an actor it is the sole owner of an
// ExternalSandbox (OwnerOf: no owner and several owners are errors); an ordinary Sandbox without an actor has no owner here,
// however many ownerReferences it has (Kind.OwnerWithoutActor).
func OwnerFor(kind Kind, refs []metav1.OwnerReference, actor *Actor) (Owner, error) {
	if actor == nil {
		if !kind.OwnerWithoutActor() {
			return Owner{}, fmt.Errorf("environment: a command from a %s without a verified member actor has no determined owner", kind)
		}
		return OwnerOf(refs)
	}
	if kind != KindSandbox {
		return Owner{}, fmt.Errorf("environment: an actor is carried beside a %s, which is not a Sandbox", kind)
	}
	if !actor.Complete() {
		return Owner{}, fmt.Errorf("environment: incomplete actor")
	}
	for _, ref := range refs {
		if ref.APIVersion == GroupVersion.String() && ref.Kind == string(actor.Kind) &&
			ref.Name == actor.Name && string(ref.UID) == actor.UID {
			return Owner{Kind: actor.Kind, Name: ref.Name, UID: string(ref.UID)}, nil
		}
	}
	return Owner{}, fmt.Errorf("environment: the actor is no owner of the environment")
}

// DesignatedBy is the environment that an Agent or ClusterAgent object designates in its status (status.sandbox or
// status.external_sandbox, exactly one of them), with the namespace of the Agent (a ClusterAgent names the namespace
// in spec.sandbox.namespace). The reference is what the Agent controller observed; it is a locator the caller
// confirms against the live environment object, not a proof.
func DesignatedBy(agent *unstructured.Unstructured) (Ref, error) {
	read := func(field string) (name, uid string) {
		name, _, _ = unstructured.NestedString(agent.Object, "status", field, "name")
		uid, _, _ = unstructured.NestedString(agent.Object, "status", field, "uid")
		return name, uid
	}
	sandboxName, sandboxUID := read("sandbox")
	externalName, externalUID := read("external_sandbox")
	var ref Ref
	switch {
	case sandboxName != "" && externalName != "":
		return Ref{}, fmt.Errorf("environment: the Agent designates both a Sandbox and an ExternalSandbox")
	case sandboxName != "":
		ref = Ref{Kind: KindSandbox, Name: sandboxName, UID: sandboxUID}
	case externalName != "":
		ref = Ref{Kind: KindExternalSandbox, Name: externalName, UID: externalUID}
	default:
		return Ref{}, fmt.Errorf("environment: the Agent designates no environment")
	}
	ref.Namespace = agent.GetNamespace()
	if ref.Namespace == "" {
		ref.Namespace, _, _ = unstructured.NestedString(agent.Object, "spec", "sandbox", "namespace")
	}
	if !ref.Complete() {
		return Ref{}, fmt.Errorf("environment: the Agent's designated %s is incomplete", ref.Kind)
	}
	return ref, nil
}
