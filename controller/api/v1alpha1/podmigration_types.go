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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// StorageSpec defines the snapshot storage target configuration.
type StorageSpec struct {
	// Location is the storage location URI (e.g. gs://bucket-name/prefix-path).
	// In multi-tenant environments, the location path must be scoped to the namespace
	// (e.g. gs://bucket-name/<namespace>/...).
	Location string `json:"location"`

	// TokenSource specifies the identity provider for access to Cloud Storage.
	// Note: TokenSource is GKE Pod Snapshots only (gke-pod-snapshots engine).
	// Supported values are "podKSA" (default: uses Workload Identity bindings
	// on the pod's Kubernetes ServiceAccount) and "federatedP4SA" (multi-tenancy:
	// uses short-lived, path-restricted tokens minted by the GKE node service account).
	// The CRIU engine uses node agent STS credentials (#290) and does not support
	// tokenSource in its storage configurations.
	// +kubebuilder:validation:Enum=podKSA;federatedP4SA
	// +optional
	TokenSource string `json:"tokenSource,omitempty"`
}

// PodMigrationSpec defines the desired config.
type PodMigrationSpec struct {
	Storage StorageSpec `json:"storage"`
}

// MigrationSourceStatistics records migration totals by workload source.
type MigrationSourceStatistics struct {
	// Source is the workload source (e.g. direct, or an arbitrary label-derived workload source).
	Source string `json:"source"`
	// Total is the total number of migrations for this source.
	Total int64 `json:"total"`
	// Succeeded is the number of successful migrations for this source.
	Succeeded int64 `json:"succeeded"`
}

// MigrationTriggerStatistics records migration totals by trigger.
type MigrationTriggerStatistics struct {
	// Trigger is the trigger type (spotPreemption, eviction, manual).
	Trigger string `json:"trigger"`
	// Total is the total number of migrations for this trigger.
	Total int64 `json:"total"`
	// Succeeded is the number of successful migrations for this trigger.
	Succeeded int64 `json:"succeeded"`
}

// PodMigrationStatistics tracks cumulative migration usage statistics.
type PodMigrationStatistics struct {
	// MigrationsTotal is the total terminal jobs recorded under this PodMigration.
	// +optional
	MigrationsTotal int64 `json:"migrationsTotal"`

	// MigrationsSucceeded is the number of jobs completing in phase Succeeded.
	// +optional
	MigrationsSucceeded int64 `json:"migrationsSucceeded"`

	// MigrationsSucceededWithoutRestore is the number of jobs completing in phase SucceededWithoutRestore.
	// +optional
	MigrationsSucceededWithoutRestore int64 `json:"migrationsSucceededWithoutRestore"`

	// MigrationsFailed is the number of jobs completing in phase Failed.
	// +optional
	MigrationsFailed int64 `json:"migrationsFailed"`

	// MigrationsFallback is the number of jobs classified as cold-start fallback (matching metrics.OutcomeFor).
	// +optional
	MigrationsFallback int64 `json:"migrationsFallback"`

	// LastMigrationTime is the completion timestamp of the most recent terminal job.
	// +optional
	LastMigrationTime *metav1.Time `json:"lastMigrationTime,omitempty"`

	// BySource is a bounded low-cardinality breakdown by workload source (direct, kubeflow-workspaces, or a label-derived source capped at 16 entries).
	// +listType=map
	// +listMapKey=source
	// +optional
	BySource []MigrationSourceStatistics `json:"bySource,omitempty"`

	// ByTrigger is a bounded low-cardinality breakdown by trigger (spotPreemption, eviction, manual).
	// +listType=map
	// +listMapKey=trigger
	// +optional
	ByTrigger []MigrationTriggerStatistics `json:"byTrigger,omitempty"`
}

// PodMigrationStatus defines the observed state.
type PodMigrationStatus struct {
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Statistics tracks cumulative migration usage statistics.
	// +optional
	Statistics *PodMigrationStatistics `json:"statistics,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type==\"Ready\")].status"
// +kubebuilder:printcolumn:name="Migrations",type="integer",JSONPath=".status.statistics.migrationsTotal"
// +kubebuilder:printcolumn:name="Succeeded",type="integer",JSONPath=".status.statistics.migrationsSucceeded"
// +kubebuilder:printcolumn:name="Failed",type="integer",JSONPath=".status.statistics.migrationsFailed"
// +kubebuilder:printcolumn:name="Last Migration",type="date",JSONPath=".status.statistics.lastMigrationTime"

// PodMigration is the Schema for the podmigrations configuration API.
type PodMigration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PodMigrationSpec   `json:"spec,omitempty"`
	Status PodMigrationStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PodMigrationList contains a list of PodMigration.
type PodMigrationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PodMigration `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PodMigration{}, &PodMigrationList{})
}
