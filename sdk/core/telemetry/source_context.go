package telemetry

import "context"

type sourceKey struct{}

// ContextWithSource carries the source context of the resource a piece of work is done for. The context value is only the label the emitting service has verified; it is never read as authority.
func ContextWithSource(ctx context.Context, s Source) context.Context {
	return context.WithValue(ctx, sourceKey{}, s)
}

func SourceFrom(ctx context.Context) Source {
	s, _ := ctx.Value(sourceKey{}).(Source)
	return s
}
