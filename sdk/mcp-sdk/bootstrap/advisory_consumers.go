package bootstrap

// ProducerAdvisoryConsumerName is the name of the durable pull consumer through which a producer client reads the
// native delivery advisories of its Tenants. It is keyed by the
// producer's ServiceAccount UID, not by a sender, because one producer reads the advisories of every Tenant it
// has senders in with one reader. AuthServer lets the producer create exactly this name, only with the tenant
// filter of one of its own senders' Workspaces, and read it; the name holds no '_', so the advisories about this
// consumer itself are stored outside every tenant scope.
func ProducerAdvisoryConsumerName(serviceAccountUID string) string {
	return "adv-producer-" + serviceAccountUID
}

// SandboxAdvisoryConsumerName is the name of the durable pull consumer that the Sandbox controller creates for one
// Sandbox lifetime to read the native delivery advisories of the Sandbox's Tenant. The Sandbox workload only
// binds and reads it; AuthServer grants exactly this name for the Sandbox UID of its verified scope.
func SandboxAdvisoryConsumerName(sandboxUID string) string {
	return "adv-sandbox-" + sandboxUID
}
