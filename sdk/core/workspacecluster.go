package core

import "sync"

// WorkspaceClusterIndex is a WorkspaceClusterCache that its owner feeds from bindings it has already observed: the
// logical cluster of a Workspace path as seen by a registration or by the lookup that every command passes anyway.
// It does no I/O and never guesses: a path whose cluster was never observed is unknown, and so is the telemetry of
// a command for it. The zero value is ready for use.
type WorkspaceClusterIndex struct {
	mu     sync.RWMutex
	byPath map[string]string
}

var _ WorkspaceClusterCache = (*WorkspaceClusterIndex)(nil)

// Observe records that the Workspace path is served by the logical cluster. A Workspace recreated under the same path
// is another logical cluster, and its observation replaces the earlier one.
func (x *WorkspaceClusterIndex) Observe(path, cluster string) {
	if path == "" || cluster == "" {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.byPath == nil {
		x.byPath = map[string]string{}
	}
	x.byPath[path] = cluster
}

func (x *WorkspaceClusterIndex) CachedLogicalCluster(path string) (string, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	cluster, ok := x.byPath[path]
	return cluster, ok
}
