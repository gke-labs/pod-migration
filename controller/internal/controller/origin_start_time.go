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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// recordOriginStartTime records in job's status when the source pod was first
// created, counting from the pod it continues if it came from an earlier warm
// move (#298). That's the source pod's own
// pod-migration.gke.io/origin-start-time annotation when it's valid and not
// later than the pod's creationTimestamp, so that a repeat move (a Spot rescue
// and then a node upgrade, say) can keep the first pod's time, and otherwise
// the pod's creationTimestamp. The time is held on the job because a
// StatefulSet creates its replacement only once the source pod is gone.
//
// Like recordSourceNode, it only sets job.Status in memory, so the value goes
// out with the status write that already ends the Pending pass, and only the
// controller is granted write access to the status subresource. It never
// replaces a recorded value and never holds the job back: a pod without a
// creationTimestamp records nothing.
func recordOriginStartTime(ctx context.Context, job *pmv1alpha1.PodMigrationJob, pod *corev1.Pod) {
	if job.Status.OriginPodStartTime != nil || pod.CreationTimestamp.IsZero() {
		return
	}
	created := pod.CreationTimestamp.Time
	origin := created
	if value, ok := pod.Annotations[util.AnnotationOriginStartTime]; ok {
		if t, valid := util.ParseOriginStartTime(value); valid && !t.After(created) {
			origin = t
		} else {
			// The value comes from the pod, so don't log a long one whole.
			logged := value
			if len(logged) > 64 {
				logged = fmt.Sprintf("<%d bytes>", len(value))
			}
			log.FromContext(ctx).Info("Ignoring the source pod's origin start time, which isn't valid or is later than its creation; recording its creation time",
				"value", logged, "creationTimestamp", created.UTC().Format(time.RFC3339))
		}
	}
	recorded := metav1.NewTime(origin)
	job.Status.OriginPodStartTime = &recorded
}
