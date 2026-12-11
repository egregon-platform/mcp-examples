package addressing

type Kind uint8

const (
	KindAgent Kind = iota + 1
	KindSandbox
	KindMcp
	KindMemoryBank
	KindTemplate
	KindAgentsGroup
	KindClusterMcp
	KindBucket
	KindClusterBucket
	KindClusterAgent
	KindClusterAgentsGroup
	KindClusterTemplate
	KindRoute
	KindClusterRoute
	KindCron
	KindClusterCron
	KindExternalSandbox
	KindExternalClient
)

const lastKind = KindExternalClient

const Group = "egregon.ai"

type GroupResource struct {
	Group    string
	Resource string
}

type kindEntry struct {
	name          string
	oneof         string
	resource      string
	clusterScoped bool
}

var kindTable = [...]kindEntry{
	KindAgent:              {"Agent", "agent", "agents", false},
	KindSandbox:            {"Sandbox", "sandbox", "sandboxes", false},
	KindMcp:                {"Mcp", "mcp", "mcps", false},
	KindMemoryBank:         {"MemoryBank", "memory_bank", "memorybanks", false},
	KindTemplate:           {"Template", "template", "templates", false},
	KindAgentsGroup:        {"AgentsGroup", "agents_group", "agentsgroups", false},
	KindClusterMcp:         {"ClusterMcp", "cluster_mcp", "clustermcps", true},
	KindBucket:             {"Bucket", "bucket", "buckets", false},
	KindClusterBucket:      {"ClusterBucket", "cluster_bucket", "clusterbuckets", true},
	KindClusterAgent:       {"ClusterAgent", "cluster_agent", "clusteragents", true},
	KindClusterAgentsGroup: {"ClusterAgentsGroup", "cluster_agents_group", "clusteragentsgroups", true},
	KindClusterTemplate:    {"ClusterTemplate", "cluster_template", "clustertemplates", true},
	KindRoute:              {"Route", "route", "routes", false},
	KindClusterRoute:       {"ClusterRoute", "cluster_route", "clusterroutes", true},
	KindCron:               {"Cron", "cron", "crons", false},
	KindClusterCron:        {"ClusterCron", "cluster_cron", "clustercrons", true},
	KindExternalSandbox:    {"ExternalSandbox", "external_sandbox", "externalsandboxes", false},
	KindExternalClient:     {"ExternalClient", "external_client", "externalclients", false},
}

func (k Kind) Valid() bool { return k >= KindAgent && k <= lastKind }

func (k Kind) String() string {
	if !k.Valid() {
		return "Kind(invalid)"
	}
	return kindTable[k].name
}

func (k Kind) ClusterScoped() bool { return k.Valid() && kindTable[k].clusterScoped }

// GroupResource is the published correspondence, never a mechanical plural.
func (k Kind) GroupResource() GroupResource {
	if !k.Valid() {
		return GroupResource{}
	}
	return GroupResource{Group: Group, Resource: kindTable[k].resource}
}

func KindFromOneofName(name string) (Kind, bool) {
	for k := KindAgent; k <= lastKind; k++ {
		if kindTable[k].oneof == name {
			return k, true
		}
	}
	return 0, false
}

func (k Kind) OneofName() string {
	if !k.Valid() {
		return ""
	}
	return kindTable[k].oneof
}
