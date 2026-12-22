package augusta

import "context"

// Caller is the authenticated key making the request.
type Caller struct {
	KeyID string
	Name  string // e.g. "ci-pipeline"
	Hint  string // e.g. "tsk_4fQ9…kNv9"
}

type ctxKey struct{}

func WithCaller(ctx context.Context, c Caller) context.Context {
	return context.WithValue(ctx, ctxKey{}, c)
}

func CallerFrom(ctx context.Context) (Caller, bool) {
	c, ok := ctx.Value(ctxKey{}).(Caller)
	return c, ok
}
