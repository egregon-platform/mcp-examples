package messagingv1alpha1

import (
	"strings"

	"github.com/zefir01/ai-platform/services/egregon/proto/egregon/memory/bankchild"
)

const VerbReflect = "reflect"

// MemoryWriteChildNamePrefix is the name prefix of the write child Mcp of a MemoryBank (memory-write-<bank UID without dashes>); the authoritative check that an Mcp is that child belongs to the Memory-controller and the AuthServer, the prefix only says which recipient may leave the profile uid empty.
const MemoryWriteChildNamePrefix = string(bankchild.Write) + "-"

// A reference without a uid names the profile by namespace and name alone, so that the Memory-controller can use the default ReflectProfile of the bank when no such
// profile exists. Every other recipient, verb and reference kind keeps the full identity (namespace, name and uid).
func AllowsUnpinnedReflectProfile(recipient *Address, verb string) bool {
	return verb == VerbReflect && strings.HasPrefix(recipient.GetMcp().GetName(), MemoryWriteChildNamePrefix)
}
