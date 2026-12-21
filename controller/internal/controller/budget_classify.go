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
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// Telling who refused the dry-run eviction (#292). Admission runs before the
// eviction looks at PodDisruptionBudgets, and the API server returns the error
// of the first gate that refused the request. The status code alone doesn't
// say which gate that was: an admission webhook can answer with any code, and
// the eviction API itself answers 500 for a pod under more than one budget.
// So these checks match the API server's own wording, and anything they don't
// recognize stays a CheckError.

// webhookCallFailurePrefix starts the message of the 500 the API server
// returns when it can't call an admission webhook whose failurePolicy is Fail.
// The webhook dispatcher wraps its ErrCallingWebhook, whose message is
// `failed calling webhook "<name>": <why>`, in apierrors.NewInternalError,
// which adds the "Internal error occurred: " prefix. See
// k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go and
// k8s.io/apiserver/pkg/util/webhook/error.go.
const webhookCallFailurePrefix = `Internal error occurred: failed calling webhook "`

// webhookCallFailure reports whether err is the API server's answer to a dry
// run that an admission webhook with failurePolicy: Fail couldn't be called
// for, and returns the webhook's name. The rest of the message carries the
// webhook's URL, which isn't fit for pod events that tenants can read, so
// callers report only the name.
//
// A webhook that did answer isn't matched, even when it answered with a 500
// of its own: the API server reports its answer as `admission webhook
// "<name>" denied the request: ...`.
func webhookCallFailure(err error) (webhook string, ok bool) {
	if !apierrors.IsInternalError(err) {
		return "", false
	}
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return "", false
	}
	rest, found := strings.CutPrefix(status.Status().Message, webhookCallFailurePrefix)
	if !found {
		return "", false
	}
	name, _, found := strings.Cut(rest, `"`)
	if !found || name == "" {
		return "", false
	}
	return name, true
}

// policyUnavailable describes, for messages, the admission webhook that a
// PolicyUnavailable check couldn't call: by name, never by the error, which
// carries the webhook's URL.
func policyUnavailable(err error) string {
	if name, ok := webhookCallFailure(err); ok {
		return fmt.Sprintf("the admission webhook %q couldn't be called", name)
	}
	return "an admission webhook couldn't be called"
}
