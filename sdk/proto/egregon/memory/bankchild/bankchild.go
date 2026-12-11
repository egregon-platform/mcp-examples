// The bank of a call, a reply or a request is established only by Verify: the owner's UID, the status reference of the child, the namespace, the function and the deterministic name must agree together,
// so a copied ownerReference, a user-supplied bank UID, the other function's child or a replaced child never names a bank.
package bankchild

import (
	"errors"
	"fmt"
	"strings"
)

type Function string

const (
	Read  Function = "memory-read"
	Write Function = "memory-write"
)

var Functions = []Function{Read, Write}

func Name(function Function, bankUID string) string {
	return string(function) + "-" + strings.ReplaceAll(bankUID, "-", "")
}

func (f Function) StatusField() string {
	if f == Read {
		return "read_mcp"
	}
	return "write_mcp"
}

func (f Function) Valid() bool { return f == Read || f == Write }

const McpKind = "Mcp"

type Ref struct {
	Kind      string
	Namespace string
	Name      string
	UID       string
}

type Owner struct {
	APIVersion string
	Kind       string
	Name       string
	UID        string
}

type Child struct {
	Namespace string
	Name      string
	UID       string
	Function  string
	Owners    []Owner
}

type Bank struct {
	Namespace string
	Name      string
	UID       string
	Children  map[Function]Ref
}

const (
	bankKind = "MemoryBank"
	apiGroup = "egregon.ai"
)

var ErrNotBankChild = errors.New("the Mcp is not the registered child of the MemoryBank")

func OwnerName(child Child) (name, uid string, err error) {
	var found []Owner
	for _, owner := range child.Owners {
		if owner.Kind == bankKind && strings.HasPrefix(owner.APIVersion, apiGroup+"/") {
			found = append(found, owner)
		}
	}
	if len(found) != 1 {
		return "", "", fmt.Errorf("%w: it has %d native MemoryBank ownerReferences, not one", ErrNotBankChild, len(found))
	}
	return found[0].Name, found[0].UID, nil
}

// Verify establishes that child is the registered child of the function of bank: the Mcp declares the function; its one
// MemoryBank ownerReference is this bank (name and UID); it lives in the bank's namespace under the deterministic name of the
// function and bank UID; and the bank's status reference of the function is exactly this Mcp (kind, namespace, name, UID).
// Whether either object is operational is the caller's, as it reads them.
func Verify(child Child, bank Bank, function Function) error {
	if !function.Valid() {
		return fmt.Errorf("%w: %q is not a bank function", ErrNotBankChild, function)
	}
	if child.Function != string(function) {
		return fmt.Errorf("%w: it declares function %q, not %q", ErrNotBankChild, child.Function, function)
	}
	ownerName, ownerUID, err := OwnerName(child)
	if err != nil {
		return err
	}
	switch {
	case bank.UID == "" || ownerUID != bank.UID || ownerName != bank.Name:
		return fmt.Errorf("%w: its owner is not this bank lifetime", ErrNotBankChild)
	case child.Namespace != bank.Namespace:
		return fmt.Errorf("%w: it is not in the namespace of the bank", ErrNotBankChild)
	case child.Name != Name(function, bank.UID):
		return fmt.Errorf("%w: its name is not the name of the %s child of the bank lifetime", ErrNotBankChild, function)
	}
	registered, recorded := bank.Children[function]
	if !recorded || registered != (Ref{Kind: McpKind, Namespace: child.Namespace, Name: child.Name, UID: child.UID}) || child.UID == "" {
		return fmt.Errorf("%w: the bank's status.%s does not record it", ErrNotBankChild, function.StatusField())
	}
	return nil
}

var tools = map[Function][]string{
	Read: {"recall", "recall_extended", "evidence_expand", "list_memories", "memory_processing_status",
		"list_mental_models", "read_mental_model", "get_mental_model_operation"},
	Write: {"reflect", "cancel_reflect", "create_mental_model", "update_mental_model", "edit_mental_model", "merge_mental_models",
		"ask_mm", "delete_memories", "delete_mental_models", "submit_result"},
}

func FunctionOfTool(tool string) (Function, bool) {
	for _, function := range Functions {
		for _, name := range tools[function] {
			if name == tool {
				return function, true
			}
		}
	}
	return "", false
}

func ToolNames(function Function) []string { return append([]string(nil), tools[function]...) }
