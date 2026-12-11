// Package telemetry is the instrumentation vocabulary and emit API of Egregon services. It has no SDK: a service that never calls core/telemetrysdk Start emits into
// the OpenTelemetry no-op providers, so library code can call it unconditionally. The source only says what the record is and never carries tenant identity as
// authority (egregon.tenant.uid is stamped by Collectors only).
package telemetry
