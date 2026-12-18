// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/eligibility"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/invariants"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// StorageCleanupFinalizer is the finalizer added to PodMigration resources
// to ensure cluster-scoped PodSnapshotStorageConfig and associated policies are
// cleaned up when the PodMigration CR is deleted.
const (
	StorageCleanupFinalizer                = util.StorageCleanupFinalizer
	OwnerUIDLabelKey                       = engine.OwnerUIDLabel
	ReasonDuplicatePodMigrationInNamespace = "DuplicatePodMigrationInNamespace"
	ReasonConflictingStorageLocation       = "ConflictingStorageLocation"
	ReasonUnscopedStorageLocation          = "UnscopedStorageLocation"
	ReasonInvalidStorageLocation           = "InvalidStorageLocation"
	// ReasonBucketReservedForRootStorage: the storage location is on a bucket
	// that --allow-bucket-root-storage-namespaces binds to another namespace.
	ReasonBucketReservedForRootStorage = "BucketReservedForRootStorage"
	ReasonStorageIsolationWarning      = "StorageIsolationWarning"
	maxDeletionDeferral                = 10 * time.Minute

	StorageIsolationModeEnforce = "enforce"
	StorageIsolationModeWarn    = "warn"
	DefaultStorageIsolationMode = StorageIsolationModeWarn

	// ReasonManagedObjectTerminating: a policy or storage object rendered for
	// the PodMigration is being deleted, so it isn't Ready until the object is
	// gone and recreated (#144).
	ReasonManagedObjectTerminating = "ManagedObjectTerminating"
	// managedObjectTerminatingRequeue is how often a reconcile that waits for
	// a managed object to finish deleting checks again. The watch on the
	// object usually wakes it sooner.
	managedObjectTerminatingRequeue = 5 * time.Second
)

// managedObjectGVKsForGroups returns the policy and storage GroupVersionKinds
// across all registered snapshot engine API groups (#135).
func managedObjectGVKsForGroups(groups []string) []schema.GroupVersionKind {
	seen := []string{}
	for _, g := range append([]string{snapshot.DefaultAPIGroup}, groups...) {
		if g != "" && !slices.Contains(seen, g) {
			seen = append(seen, g)
		}
	}
	gvks := make([]schema.GroupVersionKind, 0, 2*len(seen))
	for _, g := range seen {
		gvks = append(gvks, snapshot.StorageConfigGVK(g), snapshot.PolicyGVK(g))
	}
	return gvks
}

const (
	// ConditionEngineRoutesValid reports whether the runtime-class routes
	// of a PodMigration (engine.AnnotationRuntimeClassEngines) are valid.
	// It's set only while the PodMigration has the annotation.
	ConditionEngineRoutesValid = "EngineRoutesValid"

	// ReasonEngineRoutesValid: every route parses and names a registered
	// engine.
	ReasonEngineRoutesValid = "RoutesValid"
	// ReasonInvalidEngineRoutes: the routes don't parse, and are ignored.
	ReasonInvalidEngineRoutes = "InvalidRoutes"
	// ReasonEngineNotRegistered: a route, or a PodMigrationJob, names an
	// engine that the controller doesn't register.
	ReasonEngineNotRegistered = "EngineNotRegistered"
)

// PodMigrationReconciler reconciles a PodMigration object.
type PodMigrationReconciler struct {
	client.Client
	Scheme          *runtime.Scheme
	Recorder        record.EventRecorder
	InvariantEngine *invariants.Engine

	// Engines provides the snapshot engines whose policy and storage
	// objects a PodMigration's namespace gets: those that serve a runtime
	// class there. Optional: nil selects GKE Pod Snapshots for gVisor pods,
	// built from Client and Scheme. Overridden in tests.
	Engines *engine.Registry

	// RuntimeClassPolicy restricts rendered namespace resources to engines
	// serving runtime classes allowed by --migratable-runtime-classes when set.
	RuntimeClassPolicy *eligibility.RuntimeClassPolicy

	// StorageIsolationMode controls how cross-namespace storage conflicts are handled:
	// "warn" (default, logs and emits Warning events while allowing upgrade migration)
	// or "enforce" (fail-closed with Ready=False).
	StorageIsolationMode string

	// BucketRootStorage binds namespaces to the buckets whose root (gs://bucket or
	// gs://bucket/) their PodMigrations may use as a storage location, without
	// namespace path scoping (--allow-bucket-root-storage-namespaces). A bound bucket
	// is reserved for its namespace: PodMigrations in every other namespace are
	// refused any location on it (ReasonBucketReservedForRootStorage). Every other
	// bucket keeps the gs://<bucket>/<namespace>/... requirement. The zero value
	// binds nothing.
	BucketRootStorage util.BucketRootBindings
}

// engines returns the registry that serves the reconciler: Engines, or the
// registry of a stock deployment.
func (r *PodMigrationReconciler) engines() (*engine.Registry, error) {
	if r.Engines != nil {
		return r.Engines, nil
	}
	return engine.NewDefaultRegistry(r.Client, r.Scheme, nil)
}

// setEngineRoutesCondition reports on config whether its
// engine.AnnotationRuntimeClassEngines routes are valid. Without the
// annotation, the condition is removed.
func setEngineRoutesCondition(config *pmv1alpha1.PodMigration, registry *engine.Registry) {
	if strings.TrimSpace(config.Annotations[engine.AnnotationRuntimeClassEngines]) == "" {
		meta.RemoveStatusCondition(&config.Status.Conditions, ConditionEngineRoutesValid)
		return
	}
	cond := metav1.Condition{
		Type:               ConditionEngineRoutesValid,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonEngineRoutesValid,
		ObservedGeneration: config.Generation,
	}
	routes, err := registry.ValidatePodMigrationRoutes(config)
	switch {
	case errors.Is(err, engine.ErrEngineNotRegistered):
		cond.Status, cond.Reason = metav1.ConditionFalse, ReasonEngineNotRegistered
		cond.Message = err.Error() + "; that route is ignored"
	case err != nil:
		cond.Status, cond.Reason = metav1.ConditionFalse, ReasonInvalidEngineRoutes
		cond.Message = err.Error() + "; the annotation is ignored"
	default:
		cond.Message = "Runtime class routes: " + routes.String()
	}
	meta.SetStatusCondition(&config.Status.Conditions, cond)
}

func (r *PodMigrationReconciler) evaluateInvariants(ctx context.Context, config *pmv1alpha1.PodMigration, reconcileErr *error) {
	if !r.InvariantEngine.Enabled() || config == nil {
		return
	}
	if reconcileErr != nil && *reconcileErr != nil && config.DeletionTimestamp.IsZero() {
		return
	}

	_, _ = r.InvariantEngine.Evaluate(ctx, &invariants.ReconcileSnapshot{
		Now:              time.Now(),
		Reconciler:       "PodMigrationReconciler",
		PrimaryMigration: config,
	})
}

// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrations,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrations/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrations/finalizers,verbs=update
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrationjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshotstorageconfigs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshotpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshotstorageconfigs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshotpolicies,verbs=get;list;watch;create;update;patch;delete

func (r *PodMigrationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, reconcileErr error) {
	logger := log.FromContext(ctx)

	// Fetch the PodMigration instance
	config := &pmv1alpha1.PodMigration{}
	err := r.Get(ctx, req.NamespacedName, config)
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.InvariantEngine.ForgetObject("PodMigrationReconciler", "mig", req.Namespace, req.Name)
			var migList pmv1alpha1.PodMigrationList
			if listErr := r.List(ctx, &migList, client.InNamespace(req.Namespace)); listErr == nil {
				if selectActivePodMigration(migList.Items) == nil {
					metrics.ClearNamespaceCoverage(req.Namespace)
				}
			}
			logger.Info("PodMigration resource not found. Ignoring since object must be deleted")
			return ctrl.Result{}, nil
		}
		logger.Error(err, "Failed to get PodMigration config")
		return ctrl.Result{}, err
	}

	defer func() {
		r.evaluateInvariants(ctx, config, &reconcileErr)
	}()

	// Examine DeletionTimestamp to determine if object is under deletion
	if !config.ObjectMeta.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(config, StorageCleanupFinalizer) {
			// Check if any in-flight migrations owned by this PodMigration are running in this namespace before deleting storage config
			inFlight, err := r.listInFlightMigrations(ctx, config)
			if err != nil {
				logger.Error(err, "Failed to list PodMigrationJobs during finalization")
				return ctrl.Result{}, err
			}

			if len(inFlight) > 0 {
				if deferralExpired(config) {
					logger.Error(nil, "Deletion deferral exceeded maximum; forcing storage cleanup",
						"name", config.Name,
						"namespace", config.Namespace,
						"inFlight", inFlight)
					if r.Recorder != nil {
						r.Recorder.Eventf(config, corev1.EventTypeWarning, "DeletionDeferralTimeout",
							"Forcing cleanup after %s with %d migration(s) still in flight",
							maxDeletionDeferral, len(inFlight))
					}
					// fall through to cleanup
				} else {
					logger.Info("Postponing storage resource cleanup: active migrations in flight in namespace",
						"name", config.Name,
						"namespace", config.Namespace,
						"inFlightCount", len(inFlight),
						"jobs", inFlight)
					before := config.Status.DeepCopy()
					changed := meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
						Type:               "Ready",
						Status:             metav1.ConditionFalse,
						Reason:             "DeletionBlockedByInFlightMigrations",
						Message:            fmt.Sprintf("Deletion deferred: %d migration(s) in flight", len(inFlight)),
						ObservedGeneration: config.Generation,
					})
					if changed {
						if err := r.patchStatus(ctx, config, before); err != nil {
							logger.Error(err, "Failed to update PodMigration status during deletion deferral")
							return ctrl.Result{}, err
						}
					}
					return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
				}
			}

			logger.Info("Cleaning up storage config and policy before deletion", "name", config.Name, "namespace", config.Namespace)
			if err := r.deleteNamespaceResources(ctx, config); err != nil {
				logger.Error(err, "Failed to clean up storage resources during finalization")
				return ctrl.Result{}, err
			}

			var remainingList pmv1alpha1.PodMigrationList
			if listErr := r.List(ctx, &remainingList, client.InNamespace(config.Namespace)); listErr == nil {
				var activeCandidates []pmv1alpha1.PodMigration
				for _, item := range remainingList.Items {
					if item.Name != config.Name && item.DeletionTimestamp.IsZero() {
						activeCandidates = append(activeCandidates, item)
					}
				}
				if selectActivePodMigration(activeCandidates) == nil {
					metrics.ClearNamespaceCoverage(config.Namespace)
				}
			}
			controllerutil.RemoveFinalizer(config, StorageCleanupFinalizer)
			if err := r.Update(ctx, config); err != nil {
				logger.Error(err, "Failed to remove finalizer from PodMigration")
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	// Enforce singleton PodMigration per namespace (#60): every PodMigration CR
	// reconciles a PodSnapshotPolicy with the same selector (pod-migration.gke.io/enabled=true),
	// so at most one PodMigration CR may be active in a namespace at a time.
	var migList pmv1alpha1.PodMigrationList
	if err := r.List(ctx, &migList, client.InNamespace(req.Namespace)); err != nil {
		logger.Error(err, "Failed to list PodMigrations in namespace")
		return ctrl.Result{}, err
	}
	if active := selectActivePodMigration(migList.Items); active != nil && active.Name != config.Name {
		deferCleanup := false
		if controllerutil.ContainsFinalizer(config, StorageCleanupFinalizer) {
			inFlight, err := r.listInFlightMigrations(ctx, config)
			if err != nil {
				logger.Error(err, "Failed to list PodMigrationJobs during duplicate demotion")
				return ctrl.Result{}, err
			}
			if len(inFlight) > 0 {
				if deferralExpired(config) {
					logger.Error(nil, "Demotion deferral exceeded maximum; forcing storage cleanup",
						"name", config.Name,
						"namespace", config.Namespace,
						"inFlight", inFlight)
					if r.Recorder != nil {
						r.Recorder.Eventf(config, corev1.EventTypeWarning, "DeletionDeferralTimeout",
							"Forcing cleanup after %s with %d migration(s) still in flight",
							maxDeletionDeferral, len(inFlight))
					}
				} else {
					logger.Info("Postponing storage resource cleanup on duplicate PodMigration: active migrations in flight",
						"name", config.Name,
						"namespace", config.Namespace,
						"active", active.Name,
						"inFlightCount", len(inFlight),
						"jobs", inFlight)
					deferCleanup = true
				}
			}
			if !deferCleanup {
				if err := r.deleteNamespaceResources(ctx, config); err != nil {
					logger.Error(err, "Failed to clean up storage resources on duplicate PodMigration")
					return ctrl.Result{}, err
				}
				controllerutil.RemoveFinalizer(config, StorageCleanupFinalizer)
				if err := r.Update(ctx, config); err != nil {
					logger.Error(err, "Failed to remove finalizer from duplicate PodMigration")
					return ctrl.Result{}, err
				}
			}
		}
		msg := fmt.Sprintf("Only one PodMigration resource is allowed per namespace; active configuration is %q", active.Name)
		logger.Info("Skipping reconciliation for duplicate PodMigration in namespace",
			"name", config.Name, "namespace", config.Namespace, "active", active.Name)
		before := config.Status.DeepCopy()
		changed := meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             ReasonDuplicatePodMigrationInNamespace,
			Message:            msg,
			ObservedGeneration: config.Generation,
		})
		if changed {
			if r.Recorder != nil {
				r.Recorder.Event(config, corev1.EventTypeWarning, ReasonDuplicatePodMigrationInNamespace, msg)
			}
			if err := r.patchStatus(ctx, config, before); err != nil {
				logger.Error(err, "Failed to update status on duplicate PodMigration")
				return ctrl.Result{}, err
			}
		}
		if deferCleanup || !active.DeletionTimestamp.IsZero() {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		return ctrl.Result{}, nil
	}

	isolationMode := r.StorageIsolationMode
	if isolationMode == "" {
		isolationMode = DefaultStorageIsolationMode
	}

	// 1. Validate namespace scoping for multi-tenant isolation (#278):
	// The controller always requires the first path segment to equal the namespace and a non-empty path,
	// with the bucket root only allowed on the bucket the operator binds to the namespace
	// (--allow-bucket-root-storage-namespaces), and a bound bucket refused to every other namespace.
	if err := util.ValidateStorageLocationForNamespace(config.Spec.Storage.Location, config.Namespace, r.BucketRootStorage); err != nil {
		deferCleanup := false
		if controllerutil.ContainsFinalizer(config, StorageCleanupFinalizer) {
			inFlight, err := r.listInFlightMigrations(ctx, config)
			if err != nil {
				logger.Error(err, "Failed to list PodMigrationJobs during storage isolation cleanup")
				return ctrl.Result{}, err
			}
			if len(inFlight) > 0 {
				if deferralExpired(config) {
					logger.Error(nil, "Storage isolation deferral exceeded maximum; forcing storage cleanup",
						"name", config.Name, "namespace", config.Namespace, "inFlight", inFlight)
					if r.Recorder != nil {
						r.Recorder.Eventf(config, corev1.EventTypeWarning, "DeletionDeferralTimeout",
							"Forcing cleanup after %s with %d migration(s) still in flight",
							maxDeletionDeferral, len(inFlight))
					}
				} else {
					logger.Info("Postponing storage resource cleanup on un-scoped PodMigration: active migrations in flight",
						"name", config.Name, "namespace", config.Namespace, "inFlightCount", len(inFlight), "jobs", inFlight)
					deferCleanup = true
				}
			}
			if !deferCleanup {
				if err := r.deleteNamespaceResources(ctx, config); err != nil {
					logger.Error(err, "Failed to clean up storage resources on un-scoped PodMigration")
					return ctrl.Result{}, err
				}
				controllerutil.RemoveFinalizer(config, StorageCleanupFinalizer)
				if err := r.Update(ctx, config); err != nil {
					logger.Error(err, "Failed to remove finalizer from un-scoped PodMigration")
					return ctrl.Result{}, err
				}
			}
		}
		var locationErr *engine.StorageLocationError
		var reservedErr *util.BucketReservedError
		reason := ReasonUnscopedStorageLocation
		msg := fmt.Sprintf("Storage location %q is not scoped to namespace %q: %v",
			config.Spec.Storage.Location, config.Namespace, err)
		switch {
		case errors.As(err, &reservedErr):
			reason = ReasonBucketReservedForRootStorage
			msg = fmt.Sprintf("Storage location %q is refused: %v", config.Spec.Storage.Location, err)
		case errors.As(err, &locationErr) || strings.Contains(err.Error(), "invalid storage path") || strings.Contains(err.Error(), "invalid GCS location"):
			reason = ReasonInvalidStorageLocation
		}
		logMsg := "Refusing un-scoped storage location"
		if reason == ReasonBucketReservedForRootStorage {
			logMsg = "Refusing storage location on a bucket reserved for another namespace"
		}
		logger.Info(logMsg,
			"name", config.Name, "namespace", config.Namespace, "location", config.Spec.Storage.Location, "reason", reason)
		before := config.Status.DeepCopy()
		changed := meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             reason,
			Message:            msg,
			ObservedGeneration: config.Generation,
		})
		if changed {
			if r.Recorder != nil {
				r.Recorder.Event(config, corev1.EventTypeWarning, reason, msg)
			}
			if err := r.patchStatus(ctx, config, before); err != nil {
				logger.Error(err, "Failed to update status on un-scoped PodMigration")
				return ctrl.Result{}, err
			}
		}
		if reason == ReasonInvalidStorageLocation {
			return ctrl.Result{}, err
		}
		if deferCleanup {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	var allMigs pmv1alpha1.PodMigrationList
	if err := r.List(ctx, &allMigs); err != nil {
		logger.Error(err, "Failed to list cluster PodMigrations for storage conflict check")
		return ctrl.Result{}, err
	}

	if conflict := util.FindConflictingStoragePodMigration(config, allMigs.Items, r.BucketRootStorage); conflict != nil {
		if isolationMode == StorageIsolationModeWarn {
			logger.Info("Storage location conflict detected in warn mode; allowing reconciliation to proceed",
				"name", config.Name, "namespace", config.Namespace, "conflictingWith", conflict.Namespace+"/"+conflict.Name)
			if r.Recorder != nil {
				r.Recorder.Eventf(config, corev1.EventTypeWarning, ReasonStorageIsolationWarning,
					"Storage location %q conflicts with active PodMigration %s/%s; running in warn mode, update storage paths before enforcement",
					config.Spec.Storage.Location, conflict.Namespace, conflict.Name)
			}
		} else {
			deferCleanup := false
			if controllerutil.ContainsFinalizer(config, StorageCleanupFinalizer) {
				inFlight, err := r.listInFlightMigrations(ctx, config)
				if err != nil {
					logger.Error(err, "Failed to list PodMigrationJobs during storage conflict cleanup")
					return ctrl.Result{}, err
				}
				if len(inFlight) > 0 {
					if deferralExpired(config) {
						logger.Error(nil, "Storage conflict deferral exceeded maximum; forcing storage cleanup",
							"name", config.Name,
							"namespace", config.Namespace,
							"inFlight", inFlight)
						if r.Recorder != nil {
							r.Recorder.Eventf(config, corev1.EventTypeWarning, "DeletionDeferralTimeout",
								"Forcing cleanup after %s with %d migration(s) still in flight",
								maxDeletionDeferral, len(inFlight))
						}
					} else {
						logger.Info("Postponing storage resource cleanup on conflicting PodMigration: active migrations in flight",
							"name", config.Name,
							"namespace", config.Namespace,
							"conflict", conflict.Namespace+"/"+conflict.Name,
							"inFlightCount", len(inFlight),
							"jobs", inFlight)
						deferCleanup = true
					}
				}
				if !deferCleanup {
					if err := r.deleteNamespaceResources(ctx, config); err != nil {
						logger.Error(err, "Failed to clean up storage resources on conflicting PodMigration")
						return ctrl.Result{}, err
					}
					controllerutil.RemoveFinalizer(config, StorageCleanupFinalizer)
					if err := r.Update(ctx, config); err != nil {
						logger.Error(err, "Failed to remove finalizer from conflicting PodMigration")
						return ctrl.Result{}, err
					}
				}
			}
			msg := fmt.Sprintf("Storage location %q conflicts with active PodMigration %s/%s; shared storage locations across namespaces are refused for multi-tenant isolation",
				config.Spec.Storage.Location, conflict.Namespace, conflict.Name)
			logger.Info("Skipping reconciliation for conflicting storage location across namespaces",
				"name", config.Name, "namespace", config.Namespace, "conflictingWith", conflict.Namespace+"/"+conflict.Name)
			before := config.Status.DeepCopy()
			changed := meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				Reason:             ReasonConflictingStorageLocation,
				Message:            msg,
				ObservedGeneration: config.Generation,
			})
			if changed {
				if r.Recorder != nil {
					r.Recorder.Event(config, corev1.EventTypeWarning, ReasonConflictingStorageLocation, msg)
				}
				if err := r.patchStatus(ctx, config, before); err != nil {
					logger.Error(err, "Failed to update status on conflicting PodMigration")
					return ctrl.Result{}, err
				}
			}
			if deferCleanup || !conflict.DeletionTimestamp.IsZero() {
				return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}

	// Ensure finalizer is present
	if !controllerutil.ContainsFinalizer(config, StorageCleanupFinalizer) {
		controllerutil.AddFinalizer(config, StorageCleanupFinalizer)
		if err := r.Update(ctx, config); err != nil {
			logger.Error(err, "Failed to add finalizer to PodMigration")
			return ctrl.Result{}, err
		}
	}

	// Render the policy and storage objects of every engine that serves a
	// runtime class in the namespace, and sync each engine's objects in
	// order. For GKE Pod Snapshots that's the cluster-scoped
	// PodSnapshotStorageConfig, then the manual PodSnapshotPolicy that uses
	// it.
	registry, err := r.engines()
	if err != nil {
		logger.Error(err, "No snapshot engine registry to render the namespace resources")
		return ctrl.Result{}, err
	}
	// The status changes below are written with patchStatus, against this copy.
	before := config.Status.DeepCopy()
	setEngineRoutesCondition(config, registry)
	engines := registry.EnginesForAllowed(config, r.RuntimeClassPolicy)
	if len(engines) == 0 {
		// EnginesFor falls back to the default engine, so that isn't
		// registered.
		err := errors.New("no snapshot engine serves the namespace")
		if _, defaultErr := registry.Default(); defaultErr != nil {
			err = defaultErr
		}
		logger.Error(err, "No snapshot engine to render the namespace resources")
		return ctrl.Result{}, err
	}
	var terminating []string
	for _, eng := range engines {
		resources, err := eng.NamespaceResources(config)
		if err != nil {
			var locationErr *engine.StorageLocationError
			if errors.As(err, &locationErr) {
				meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
					Type:               "Ready",
					Status:             metav1.ConditionFalse,
					Reason:             "InvalidStorageLocation",
					Message:            err.Error(),
					ObservedGeneration: config.Generation,
				})
				if updateErr := r.patchStatus(ctx, config, before); updateErr != nil {
					logger.Error(updateErr, "Failed to update status on invalid storage location")
				}
			}
			return ctrl.Result{}, err
		}

		for _, desired := range resources {
			logger.Info("Syncing "+desired.GetKind(), "engine", eng.Name(), "name", desired.GetName(), "namespace", desired.GetNamespace())
			deleting, err := r.syncResource(ctx, desired)
			if err != nil {
				logger.Error(err, "Failed to sync "+desired.GetKind(), "engine", eng.Name(), "name", desired.GetName())
				return ctrl.Result{}, err
			}
			if deleting {
				terminating = append(terminating, managedObjectRef(desired))
			}
		}
	}

	// A managed object that is being deleted is left alone until it's gone,
	// then recreated (#144). Until then the PodMigration isn't Ready. The
	// watch on the object wakes this reconcile once it's deleted; the requeue
	// covers a deletion event that doesn't map back to this PodMigration.
	if len(terminating) > 0 {
		logger.Info("Waiting for managed objects to finish deleting before recreating them", "objects", terminating)
		meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             ReasonManagedObjectTerminating,
			Message:            fmt.Sprintf("Waiting for %s to finish deleting; it is recreated once gone", strings.Join(terminating, ", ")),
			ObservedGeneration: config.Generation,
		})
		if err := r.patchStatus(ctx, config, before); err != nil {
			logger.Error(err, "Failed to update PodMigration status while a managed object is terminating")
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: managedObjectTerminatingRequeue}, nil
	}

	// Set status condition to Ready
	meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "Reconciled",
		Message:            "Storage config and policy synced successfully",
		ObservedGeneration: config.Generation,
	})
	if err := r.patchStatus(ctx, config, before); err != nil {
		logger.Error(err, "Failed to update PodMigration status")
		return ctrl.Result{}, err
	}

	r.updateCoverageMetrics(ctx, config, registry)

	return ctrl.Result{}, nil
}

func (r *PodMigrationReconciler) updateCoverageMetrics(ctx context.Context, config *pmv1alpha1.PodMigration, registry *engine.Registry) {
	if err := ComputeCoverageForNamespace(ctx, r.Client, config, registry, r.RuntimeClassPolicy); err != nil {
		log.FromContext(ctx).Error(err, "Skipping coverage metrics update on transient or list error", "namespace", config.Namespace)
	}
}

// patchStatus writes the changes that this reconcile made to config's status
// since before, as a JSON merge patch. The patch carries no resourceVersion, so
// a config read from a stale cache, one that hasn't seen the previous
// reconcile's status write yet, doesn't make the write fail with a conflict
// (#142). Nothing is written when the status is unchanged.
//
// A merge patch replaces status.conditions as a whole (custom resources don't
// support strategic merge patch), so a write computed from a stale copy can
// overwrite newer conditions and restamp a LastTransitionTime. This reconciler
// is the sole writer of status.conditions on PodMigration; terminal
// PodMigrationJob completions record cumulative statistics via merge-patch
// targeting status.statistics alone. Because status.conditions and
// status.statistics are independent keys, JSON merge patches to one do not
// overwrite or conflict with the other.
func (r *PodMigrationReconciler) patchStatus(ctx context.Context, config *pmv1alpha1.PodMigration, before *pmv1alpha1.PodMigrationStatus) error {
	if equality.Semantic.DeepEqual(before, &config.Status) {
		return nil
	}
	orig := config.DeepCopy()
	orig.Status = *before
	return r.Status().Patch(ctx, config, client.MergeFrom(orig))
}

// getPSSCName names a PodMigration's cluster-scoped PodSnapshotStorageConfig.
func getPSSCName(namespace, name string) string {
	return engine.PodSnapshotStorageConfigName(namespace, name)
}

// getPSPManualName names a PodMigration's PodSnapshotPolicy.
func getPSPManualName(name string) string {
	return engine.PodSnapshotPolicyName(name)
}

// deleteNamespaceResources deletes the policy and storage objects that the
// engines rendered for config.
func (r *PodMigrationReconciler) deleteNamespaceResources(ctx context.Context, config *pmv1alpha1.PodMigration) error {
	if err := r.deleteStorageResources(ctx, config.Namespace, config.Name, config.UID); err != nil {
		return err
	}
	return r.deleteEngineResources(ctx, config)
}

// lookupStorageLocation stands in for a storage location that an engine
// rejects, where only the identity of the rendered objects matters.
const lookupStorageLocation = "gs://placeholder"

// renderForLookup renders the objects that eng syncs for pm, to find or
// delete them: callers use only their kinds, namespaces and names, which
// don't depend on the storage location. The location can be edited to one
// the engine rejects (*engine.StorageLocationError) after the objects were
// synced, so in that case it renders them for a shallow copy of pm with a
// placeholder location instead (#233). The result must never be synced.
func renderForLookup(eng engine.Engine, pm *pmv1alpha1.PodMigration) ([]*unstructured.Unstructured, error) {
	resources, err := eng.NamespaceResources(pm)
	var locationErr *engine.StorageLocationError
	if err == nil || pm == nil || !errors.As(err, &locationErr) {
		return resources, err
	}
	withPlaceholder := *pm
	withPlaceholder.Spec.Storage.Location = lookupStorageLocation
	return eng.NamespaceResources(&withPlaceholder)
}

// deleteEngineResources deletes the objects that engines other than GKE Pod
// Snapshots rendered for config; deleteStorageResources deletes GKE Pod
// Snapshots' objects. Routes can change after objects were synced, so it
// renders the objects of every registered engine, skipping an engine that
// can't render them, and deletes those that exist, in reverse sync order.
// An engine that only rejects the storage location still renders them
// (renderForLookup). An object labeled as rendered for another PodMigration
// (OwnerUIDLabel) is kept.
func (r *PodMigrationReconciler) deleteEngineResources(ctx context.Context, config *pmv1alpha1.PodMigration) error {
	registry, err := r.engines()
	if err != nil || registry == nil {
		return nil
	}
	for _, name := range registry.Names() {
		eng, ok := registry.Get(name)
		if !ok {
			continue
		}
		if _, isGKE := eng.(*engine.GKEPodSnapshots); isGKE {
			continue
		}
		resources, err := renderForLookup(eng, config)
		if err != nil {
			log.FromContext(ctx).Info("Not cleaning up an engine's objects: it can't render them",
				"engine", name, "error", err.Error())
			continue
		}
		for i := len(resources) - 1; i >= 0; i-- {
			if err := r.deleteOwnedResource(ctx, resources[i], config.UID); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteOwnedResource deletes the live object that rendered names, unless
// its OwnerUIDLabel names a PodMigration other than ownerUID. A missing
// object or kind is already deleted.
func (r *PodMigrationReconciler) deleteOwnedResource(ctx context.Context, rendered *unstructured.Unstructured, ownerUID types.UID) error {
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(rendered.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(rendered), live); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("failed to get %s %s: %w", rendered.GetKind(), rendered.GetName(), err)
	}
	if owner := live.GetLabels()[OwnerUIDLabelKey]; owner != "" && ownerUID != "" && owner != string(ownerUID) {
		log.FromContext(ctx).Info("Skipping deletion: owner-uid does not match (recreated by another PodMigration)",
			"kind", rendered.GetKind(), "name", rendered.GetName(), "expectedUID", ownerUID, "actualUID", owner)
		return nil
	}
	if err := r.Delete(ctx, live); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return fmt.Errorf("failed to delete %s %s: %w", rendered.GetKind(), rendered.GetName(), err)
	}
	return nil
}

func (r *PodMigrationReconciler) deleteStorageResources(ctx context.Context, namespace, name string, expectedOwnerUID types.UID) error {
	// Note: Clusters predating PR #5 might still have a legacy psp-<name>-on-delete
	// policy that is not tracked or deleted here.

	// 1. Delete cluster-scoped PodSnapshotStorageConfig (asserting ownership)
	psscName := getPSSCName(namespace, name)
	pssc := &unstructured.Unstructured{}
	pssc.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "podsnapshot.gke.io",
		Version: "v1",
		Kind:    "PodSnapshotStorageConfig",
	})
	pssc.SetName(psscName)
	if err := r.Get(ctx, types.NamespacedName{Name: psscName}, pssc); err != nil {
		if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
			return fmt.Errorf("failed to get PodSnapshotStorageConfig %s: %w", psscName, err)
		}
	} else {
		psscLabels := pssc.GetLabels()
		// Only delete if owner-uid matches or is absent (legacy)
		if expectedOwnerUID != "" && psscLabels != nil && psscLabels[OwnerUIDLabelKey] != "" && psscLabels[OwnerUIDLabelKey] != string(expectedOwnerUID) {
			log.FromContext(ctx).Info("Skipping PSSC deletion: owner-uid does not match (recreated by another PodMigration)",
				"pssc", psscName, "expectedUID", expectedOwnerUID, "actualUID", psscLabels[OwnerUIDLabelKey])
		} else {
			if err := r.Delete(ctx, pssc); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				return fmt.Errorf("failed to delete PodSnapshotStorageConfig %s: %w", psscName, err)
			}
		}
	}

	// 2. Delete namespaced PodSnapshotPolicy (manual)
	pspManualName := getPSPManualName(name)
	pspManual := &unstructured.Unstructured{}
	pspManual.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "podsnapshot.gke.io",
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	pspManual.SetName(pspManualName)
	pspManual.SetNamespace(namespace)
	if err := r.Delete(ctx, pspManual); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return fmt.Errorf("failed to delete PodSnapshotPolicy %s: %w", pspManualName, err)
	}

	return nil
}

func isPMJOwnedByPodMigration(pmj *pmv1alpha1.PodMigrationJob, config *pmv1alpha1.PodMigration, renderedPolicyNames ...string) bool {
	for _, ref := range pmj.OwnerReferences {
		if ref.Kind == "PodMigration" {
			if (ref.UID != "" && ref.UID == config.UID) || ref.Name == config.Name {
				return true
			}
		}
	}
	if pmj.Labels != nil {
		if name, ok := pmj.Labels["pod-migration.gke.io/podmigration-name"]; ok && name == config.Name {
			return true
		}
		if uid, ok := pmj.Labels[OwnerUIDLabelKey]; ok && string(config.UID) != "" && uid == string(config.UID) {
			return true
		}
	}
	if pmj.Annotations != nil && config.Name != "" {
		if policyName := pmj.Annotations[util.AnnotationPodSnapshotPolicy]; policyName != "" {
			if policyName == getPSPManualName(config.Name) || policyName == config.Name {
				return true
			}
			for _, rendered := range renderedPolicyNames {
				if rendered != "" && policyName == rendered {
					return true
				}
			}
		}
	}
	return false
}

// renderedPolicyNames names the objects that the registered engines render in
// config's namespace, which are their policies. A job records the policy that
// serves it, so these names tie a job to config (isPMJOwnedByPodMigration).
// An invalid storage location doesn't hide them (renderForLookup).
func (r *PodMigrationReconciler) renderedPolicyNames(config *pmv1alpha1.PodMigration) []string {
	if config == nil {
		return nil
	}
	registry, err := r.engines()
	if err != nil || registry == nil {
		return nil
	}
	var names []string
	for _, engName := range registry.Names() {
		eng, ok := registry.Get(engName)
		if !ok {
			continue
		}
		resources, err := renderForLookup(eng, config)
		if err != nil {
			continue
		}
		for _, res := range resources {
			if res != nil && res.GetNamespace() == config.Namespace && res.GetName() != "" {
				names = append(names, res.GetName())
			}
		}
	}
	return names
}

func (r *PodMigrationReconciler) listInFlightMigrations(ctx context.Context, config *pmv1alpha1.PodMigration) ([]string, error) {
	var pmjList pmv1alpha1.PodMigrationJobList
	if err := r.List(ctx, &pmjList, client.InNamespace(config.Namespace)); err != nil {
		return nil, err
	}
	extraPolicies := r.renderedPolicyNames(config)
	var inFlight []string
	for _, pmj := range pmjList.Items {
		if !isPMJOwnedByPodMigration(&pmj, config, extraPolicies...) {
			continue
		}
		switch pmj.Status.Phase {
		case pmv1alpha1.PodMigrationJobPhaseSucceeded,
			pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore,
			pmv1alpha1.PodMigrationJobPhaseFailed:
			// Terminal state: safe to ignore
			continue
		default:
			inFlight = append(inFlight, pmj.Name)
		}
	}
	return inFlight, nil
}

func deferralExpired(config *pmv1alpha1.PodMigration) bool {
	if !config.DeletionTimestamp.IsZero() && time.Since(config.DeletionTimestamp.Time) > maxDeletionDeferral {
		return true
	}
	if cond := meta.FindStatusCondition(config.Status.Conditions, "Ready"); cond != nil &&
		cond.Status == metav1.ConditionFalse && !cond.LastTransitionTime.IsZero() &&
		time.Since(cond.LastTransitionTime.Time) > maxDeletionDeferral {
		return true
	}
	return false
}

// syncResource creates desired if it doesn't exist. Otherwise it patches only
// the fields this controller owns: spec, which is reverted to desired
// (including removing keys someone else added), and the labels set on
// desired. Labels, annotations and finalizers that other components add, such
// as a snapshot engine's selector label, are left untouched. Nothing is
// written when the object is already in the desired state.
//
// An object that is being deleted is left alone, and syncResource reports it
// as terminating: it only waits for other components to remove their
// finalizers, and it can be recreated only once it's gone (#144).
func (r *PodMigrationReconciler) syncResource(ctx context.Context, desired *unstructured.Unstructured) (terminating bool, err error) {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(desired.GroupVersionKind())
	err = r.Get(ctx, client.ObjectKeyFromObject(desired), existing)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, r.Create(ctx, desired)
		}
		return false, err
	}
	if existing.GetDeletionTimestamp() != nil {
		return true, nil
	}

	updated := existing.DeepCopy()
	updated.Object["spec"] = runtime.DeepCopyJSONValue(desired.Object["spec"])
	if ownLabels := desired.GetLabels(); len(ownLabels) > 0 {
		labels := updated.GetLabels()
		if labels == nil {
			labels = make(map[string]string, len(ownLabels))
		}
		for k, v := range ownLabels {
			labels[k] = v
		}
		updated.SetLabels(labels)
	}

	// A JSON merge patch computed against the live object carries only what
	// differs: spec drift (keys added elsewhere become null) and our labels.
	patch := client.MergeFrom(existing)
	data, err := patch.Data(updated)
	if err != nil {
		return false, fmt.Errorf("computing patch for %s %s: %w", desired.GetKind(), desired.GetName(), err)
	}
	if string(data) == "{}" {
		return false, nil
	}
	return false, r.Patch(ctx, updated, patch)
}

// managedObjectRef names a managed object for logs and status messages:
// its kind, then namespace/name, or just its name if it's cluster-scoped.
func managedObjectRef(obj *unstructured.Unstructured) string {
	if obj.GetNamespace() == "" {
		return obj.GetKind() + " " + obj.GetName()
	}
	return obj.GetKind() + " " + obj.GetNamespace() + "/" + obj.GetName()
}

// selectActivePodMigration deterministically elects the single active PodMigration
// CR in a namespace; see util.SelectActivePodMigration.
func selectActivePodMigration(items []pmv1alpha1.PodMigration) *pmv1alpha1.PodMigration {
	return util.SelectActivePodMigration(items)
}

func (r *PodMigrationReconciler) enqueueNamespacePeers(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.enqueuePeers(ctx, obj)
}

func (r *PodMigrationReconciler) enqueuePeers(ctx context.Context, obj client.Object) []reconcile.Request {
	var list pmv1alpha1.PodMigrationList
	if err := r.List(ctx, &list); err != nil {
		return nil
	}
	pm, ok := obj.(*pmv1alpha1.PodMigration)
	var objBucket string
	if ok && pm != nil {
		objBucket, _, _ = util.ParseStorageLocation(pm.Spec.Storage.Location)
	}

	var reqs []reconcile.Request
	for _, item := range list.Items {
		if item.Namespace == obj.GetNamespace() && item.Name == obj.GetName() {
			continue
		}
		// Enqueue peers in the same namespace (for singleton election)
		if item.Namespace == obj.GetNamespace() {
			reqs = append(reqs, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: item.Namespace,
					Name:      item.Name,
				},
			})
			continue
		}
		// Enqueue peers in other namespaces that share the bucket (for storage conflict evaluation)
		if objBucket != "" {
			itemBucket, _, _ := util.ParseStorageLocation(item.Spec.Storage.Location)
			if itemBucket == objBucket {
				reqs = append(reqs, reconcile.Request{
					NamespacedName: types.NamespacedName{
						Namespace: item.Namespace,
						Name:      item.Name,
					},
				})
			}
		}
	}
	return reqs
}

// podMigrationsForManagedObject maps an event on a policy or storage object
// to the PodMigration it was rendered for: the one whose engines render an
// object of the same kind, namespace and name. That's the owner whether or
// not the object still carries OwnerUIDLabel, and for a storage config left
// behind by a PodMigration that was deleted and recreated under the same
// name, it's the new PodMigration. Objects that no PodMigration renders map
// to nothing.
func (r *PodMigrationReconciler) podMigrationsForManagedObject(ctx context.Context, obj client.Object) []reconcile.Request {
	logger := log.FromContext(ctx)
	registry, err := r.engines()
	if err != nil {
		logger.Error(err, "No snapshot engine registry to map a managed object to its PodMigration")
		return nil
	}
	gk := obj.GetObjectKind().GroupVersionKind().GroupKind()

	// A namespaced object is rendered for a PodMigration in its namespace; a
	// cluster-scoped one, such as the storage config, can belong to any.
	var opts []client.ListOption
	if obj.GetNamespace() != "" {
		opts = append(opts, client.InNamespace(obj.GetNamespace()))
	}
	var list pmv1alpha1.PodMigrationList
	if err := r.List(ctx, &list, opts...); err != nil {
		logger.Error(err, "Failed to list PodMigrations to map a managed object", "kind", gk.Kind, "name", obj.GetName())
		return nil
	}

	var reqs []reconcile.Request
	for i := range list.Items {
		pm := &list.Items[i]
		if rendersObject(registry, pm, gk, obj.GetNamespace(), obj.GetName()) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(pm)})
		}
	}
	return reqs
}

// rendersObject reports whether the engines that serve pm render an object of
// kind gk named namespace/name. An engine that can't render pm's objects
// renders nothing; one that only rejects pm's storage location still renders
// them (renderForLookup), so an event on an object synced before the location
// was edited still maps to pm.
func rendersObject(registry *engine.Registry, pm *pmv1alpha1.PodMigration, gk schema.GroupKind, namespace, name string) bool {
	for _, eng := range registry.EnginesFor(pm) {
		resources, err := renderForLookup(eng, pm)
		if err != nil {
			continue
		}
		for _, res := range resources {
			if res.GroupVersionKind().GroupKind() == gk && res.GetNamespace() == namespace && res.GetName() == name {
				return true
			}
		}
	}
	return false
}

// podMigrationIgnoreStatisticsOnlyPredicate filters out update events where only
// status.statistics changed, preventing status metrics writes from triggering
// unnecessary reconciles, peer enqueues, and namespace coverage pod listings.
func podMigrationIgnoreStatisticsOnlyPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			oldPM, ok1 := e.ObjectOld.(*pmv1alpha1.PodMigration)
			newPM, ok2 := e.ObjectNew.(*pmv1alpha1.PodMigration)
			if !ok1 || !ok2 {
				return true
			}
			if oldPM.Generation != newPM.Generation {
				return true
			}
			if !equality.Semantic.DeepEqual(oldPM.DeletionTimestamp, newPM.DeletionTimestamp) {
				return true
			}
			if !equality.Semantic.DeepEqual(oldPM.Finalizers, newPM.Finalizers) {
				return true
			}
			if !equality.Semantic.DeepEqual(oldPM.Labels, newPM.Labels) ||
				!equality.Semantic.DeepEqual(oldPM.Annotations, newPM.Annotations) {
				return true
			}
			if !equality.Semantic.DeepEqual(oldPM.Status.Conditions, newPM.Status.Conditions) {
				return true
			}
			// Only status.statistics (or other non-reconciled fields) changed
			return false
		},
	}
}

// SetupWithManager sets up the controller with the Manager.
//
// Besides PodMigrations, it watches the policy and storage objects that the
// reconciler syncs, so a spec edit is reverted and a deleted object is
// recreated without waiting for the next PodMigration event (#144). Like the
// PodMigrationJob reconciler, it skips a kind whose CRD isn't installed: the
// controller still starts, and syncing that kind fails until it's installed
// and the controller restarts.
func (r *PodMigrationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	logger := mgr.GetLogger().WithName("podmigration-setup")
	pred := podMigrationIgnoreStatisticsOnlyPredicate()
	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&pmv1alpha1.PodMigration{}, builder.WithPredicates(pred)).
		Watches(&pmv1alpha1.PodMigration{}, handler.EnqueueRequestsFromMapFunc(r.enqueuePeers), builder.WithPredicates(pred))

	var groups []string
	if registry, err := r.engines(); err == nil && registry != nil {
		groups = registry.APIGroups()
	}
	for _, gvk := range managedObjectGVKsForGroups(groups) {
		watch, err := shouldWatchCRD(mgr.GetRESTMapper(), gvk)
		if err != nil {
			return err
		}
		if !watch {
			logger.Info(gvk.Kind+" CRD not registered; not watching it", "apiGroup", gvk.Group)
			continue
		}
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		bldr = bldr.Watches(obj, handler.EnqueueRequestsFromMapFunc(r.podMigrationsForManagedObject))
	}
	return bldr.Complete(r)
}
