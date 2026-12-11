package mcpsdk

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/zefir01/ai-platform/services/egregon/core/lifecycle"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/bootstrap"
)

func leaseName(doc *bootstrap.Document) string { return bootstrap.StatusLeaseName(doc.Controller.UID) }

// client-go's LeaseLock creates the Lease with a name, a namespace and labels only and updates the object it read, so the owner reference and the hold have to be on the object before the election starts.
// A Lease of this lifetime that an older process created without them is given them by an update of the object that was read, which keeps every finalizer and annotation another writer put there.
// A hold that was released (its stamp stands, its finalizer does not) is not put back, and a Lease that is already being deleted cannot take a new finalizer, so it is served as it is.
// blockOwnerDeletion is not set: it would need the right to update McpController finalizers, which the controller does not have.
func ensureLeaseOwnedByController(ctx context.Context, kube kubernetes.Interface, doc *bootstrap.Document) error {
	owner := metav1.OwnerReference{
		APIVersion: apiGroup + "/" + apiVersion, Kind: "McpController", Name: doc.Controller.Name, UID: types.UID(doc.Controller.UID),
	}
	hold, err := lifecycle.NewHold(lifecycle.ProducerMcp, doc.Controller.UID)
	if err != nil {
		return fmt.Errorf("%w: the hold of McpController %s: %v", ErrInvalidConfiguration, doc.Controller.Name, err)
	}
	leases := kube.CoordinationV1().Leases(doc.Controller.Namespace)
	name := leaseName(doc)
	for {
		lease, err := leases.Get(ctx, name, metav1.GetOptions{})
		err = answered("get", coordinationv1.SchemeGroupVersion.WithResource("leases"), name, err)
		if apierrors.IsNotFound(err) {
			created := &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: doc.Controller.Namespace, OwnerReferences: []metav1.OwnerReference{owner}},
			}
			lifecycle.ChildMetadata("Lease", hold).ApplyTo(created)
			_, err = leases.Create(ctx, created, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				continue
			}
			return wrapLease(err, "create", doc, name)
		}
		if err != nil {
			return wrapLease(err, "read", doc, name)
		}
		owned := slices.ContainsFunc(lease.OwnerReferences, func(have metav1.OwnerReference) bool { return have.UID == owner.UID })
		_, outcome := lifecycle.AddHoldOps(lease, hold)
		if outcome == lifecycle.AddInvalid {
			return fmt.Errorf("%w: the hold of McpController %s is not a valid key", ErrInvalidConfiguration, doc.Controller.Name)
		}
		if owned && outcome != lifecycle.AddWrite {
			return nil
		}
		if !owned {
			lease.OwnerReferences = append(lease.OwnerReferences, owner)
		}
		if outcome == lifecycle.AddWrite {
			lifecycle.ChildMetadata("Lease", hold).ApplyTo(lease)
		}
		_, err = leases.Update(ctx, lease, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) {
			continue
		}
		return wrapLease(err, "set the owner and the hold of", doc, name)
	}
}

func wrapLease(err error, what string, doc *bootstrap.Document, name string) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s Lease %s/%s of McpController %s: %w", what, doc.Controller.Namespace, name, doc.Controller.Name, err)
}

// Another replica treats the Lease as expired leaseDuration after ITS OWN observation of the last change of the record (client-go keeps that observation time, not the leader's RenewTime),
// so a replica that started later counts from its own first observation.
const (
	leaseDuration       = 60 * time.Second
	leaseRenewDeadline  = 40 * time.Second
	leaseRetryPeriod    = 8 * time.Second
	leaseReleaseTimeout = 5 * time.Second
)

// Only the replica that holds the Lease discovers the shared catalogue and writes Mcp.status. Delivery of calls is not coordinated here; replicas share the durable consumers.
func startLeaseElection(ctx context.Context, kube kubernetes.Interface, doc *bootstrap.Document, log *slog.Logger) (*leaderelection.LeaderElector, <-chan struct{}, error) {
	host, _ := os.Hostname()
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Namespace: doc.Controller.Namespace, Name: leaseName(doc)},
			Client:     kube.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: host + "_" + string(uuid.NewUUID())},
		},
		LeaseDuration:   leaseDuration,
		RenewDeadline:   leaseRenewDeadline,
		RetryPeriod:     leaseRetryPeriod,
		ReleaseOnCancel: true,
		Name:            "egregon-mcp-status",
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { log.Info("this replica now writes the shared Mcp status") },
			OnStoppedLeading: func() { log.Info("this replica no longer writes the shared Mcp status") },
		},
	})
	if err != nil {
		return nil, nil, err
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for ctx.Err() == nil {
			elector.Run(ctx)
		}
	}()
	return elector, stopped, nil
}

// awaitLeaseRelease waits, for at most leaseReleaseTimeout, until the election started by startLeaseElection has ended.
// For a replica that held the Lease its ending follows client-go's attempt to release it (the context is cancelled and
// ReleaseOnCancel is set), but it does not say the attempt succeeded: a refused or conflicting write ends it as well.
// A replica that was only waiting to acquire returns without any release attempt (leaderelection.go acquire). client-go
// logs a failed release itself.
func awaitLeaseRelease(stopped <-chan struct{}, log *slog.Logger) {
	select {
	case <-stopped:
	case <-time.After(leaseReleaseTimeout):
		log.Warn("the election did not end in time, so the status Lease may not have been released; the next replica takes it after it expires", "timeout", leaseReleaseTimeout.String())
	}
}
