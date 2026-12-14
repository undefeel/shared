package folder

import "context"

type inboundSnapshotContextKey struct{}

// MassProtectionEnabled reports whether the durable folder admission gate has
// been successfully enabled. A disabled folder retains its legacy peer path.
func (f *Folder) MassProtectionEnabled() bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	enabled := f.massEnabled
	f.mu.Unlock()
	return enabled
}

// WithInboundSnapshot binds one complete inbound admission to downstream
// fetch and apply operations. The evidence remains immutable and in-process.
func WithInboundSnapshot(ctx context.Context, evidence *InboundSnapshotEvidence) context.Context {
	if evidence == nil {
		return ctx
	}
	return context.WithValue(ctx, inboundSnapshotContextKey{}, evidence)
}

func inboundSnapshotFromContext(ctx context.Context) *InboundSnapshotEvidence {
	if ctx == nil {
		return nil
	}
	evidence, _ := ctx.Value(inboundSnapshotContextKey{}).(*InboundSnapshotEvidence)
	return evidence
}
