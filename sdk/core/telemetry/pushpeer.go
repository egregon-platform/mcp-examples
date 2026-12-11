package telemetry

// The workload push peer is the one destination to which the operators let the workloads of customers send their own OTLP logs, traces and metrics. It is a fixed platform peer of the operators' network policies, never a customer setting.
const (
	PushPeerNamespace = "observability"
	PushPeerLabelKey  = "app"
	PushPeerLabelVal  = "telemetry-router"
)

var PushPeerPorts = []int32{4317, 4318}
