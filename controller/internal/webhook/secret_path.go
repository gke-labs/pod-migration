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

package webhook

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/gke-labs/pod-migration/controller/internal/metrics"
)

// The placeholders that stand for the webhook path secrets in the install
// manifests until the operator fills them in.
const (
	EvictionWebhookPathSecretPlaceholder = "<YOUR_EVICTION_WEBHOOK_PATH_SECRET>"
	MutatingWebhookPathSecretPlaceholder = "<YOUR_MUTATING_WEBHOOK_PATH_SECRET>"
)

// unknownWebhook labels a rejected request whose path isn't under any webhook
// path.
const unknownWebhook = "unknown"

// A webhook path secret is 32 to 128 lowercase letters, digits and '-',
// starting and ending with a letter or digit: the API server only accepts a
// webhook path whose segments are DNS-1123 subdomains. `openssl rand -hex 32`
// makes one.
const (
	minWebhookPathSecretLen = 32
	maxWebhookPathSecretLen = 128
)

var webhookPathSecretChars = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

// WebhookPathSecrets returns the secret of each of the controller's webhook
// paths. The eviction webhook, the only one that changes the cluster (it
// creates PodMigrationJobs), has a secret of its own: an error from a
// failurePolicy: Fail webhook includes that webhook's URL, and it must never
// hold the secret that can start a migration. The mutating webhooks, which
// only answer with a patch, share the other secret.
func WebhookPathSecrets(eviction, mutating string) map[string]string {
	return map[string]string{
		EvictionPath:       eviction,
		SchedulingGatePath: mutating,
		StatusPath:         mutating,
		FencePath:          mutating,
	}
}

// LoadWebhookPathSecrets reads the eviction and the mutating webhook path
// secrets from their files, checks each with ValidateWebhookPathSecret and
// that they differ, and returns them by webhook path, as WebhookPathSecrets
// does. Errors name the flag or the file but never include a secret.
func LoadWebhookPathSecrets(evictionFile, mutatingFile string) (map[string]string, error) {
	eviction, err := loadWebhookPathSecret("eviction", evictionFile)
	if err != nil {
		return nil, err
	}
	mutating, err := loadWebhookPathSecret("mutating", mutatingFile)
	if err != nil {
		return nil, err
	}
	if eviction == mutating {
		return nil, errors.New("the eviction and mutating webhook path secrets are the same: give one a new value with patches/fill-webhook-path-secrets.sh --rotate eviction (see the install guide)")
	}
	return WebhookPathSecrets(eviction, mutating), nil
}

// loadWebhookPathSecret reads one webhook path secret, which (eviction or
// mutating), from file, without the whitespace around it.
func loadWebhookPathSecret(which, file string) (string, error) {
	if file == "" {
		return "", fmt.Errorf("--%s-webhook-path-secret-file is required: the webhooks are served only at their secret path", which)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("reading the %s webhook path secret: %w", which, err)
	}
	secret := strings.TrimSpace(string(data))
	if err := ValidateWebhookPathSecret(secret); err != nil {
		return "", fmt.Errorf("the %s webhook path secret in %s %w", which, file, err)
	}
	return secret, nil
}

// ValidateWebhookPathSecret returns why secret can't be a webhook path secret,
// or nil. The error never includes secret.
func ValidateWebhookPathSecret(secret string) error {
	switch {
	case secret == "":
		return errors.New("is empty")
	case strings.Contains(secret, "<YOUR_"):
		return errors.New("still holds its placeholder: fill in the install manifest with patches/fill-webhook-path-secrets.sh (see the install guide)")
	case len(secret) < minWebhookPathSecretLen || len(secret) > maxWebhookPathSecretLen:
		return fmt.Errorf("must be %d to %d characters long", minWebhookPathSecretLen, maxWebhookPathSecretLen)
	case !webhookPathSecretChars.MatchString(secret):
		return errors.New("may only contain lowercase letters, digits and '-', and must start and end with a letter or digit")
	}
	return nil
}

// SecretPathServer is a webhook.Server that serves each webhook registered on
// it only at <path>/<secret>, with the secret of that path, and answers 404
// to every other path. The API server finds the secrets in the webhook
// configurations, which only cluster administrators can read by default, so a
// caller that can merely reach the webhook port can't call the webhooks.
//
// The webhooks register on a second server, which is never started, under
// their plain path. controller-runtime logs each registered path and labels
// its webhook metrics with it, so a secret must never reach it.
type SecretPathServer struct {
	// Server serves on the network. Its mux only routes every request to
	// serveSecretPath.
	webhook.Server

	front      *http.ServeMux
	handlers   webhook.Server
	handlerMux *http.ServeMux
	// secrets holds the secret of each webhook path.
	secrets map[string][]byte
}

// NewSecretPathServer returns a SecretPathServer that serves on opts (its
// WebhookMux is replaced) and serves the webhook at each path in secrets only
// at that path followed by /<its secret>. Like Register, it panics on a secret
// that ValidateWebhookPathSecret rejects: callers check secrets first.
func NewSecretPathServer(opts webhook.Options, secrets map[string]string) *SecretPathServer {
	s := &SecretPathServer{
		front:      http.NewServeMux(),
		handlerMux: http.NewServeMux(),
		secrets:    make(map[string][]byte, len(secrets)),
	}
	for path, secret := range secrets {
		if err := ValidateWebhookPathSecret(secret); err != nil {
			panic(fmt.Sprintf("the secret of webhook path %q %v", path, err))
		}
		s.secrets[path] = []byte(secret)
		// Each webhook's series starts at 0, so that increase() sees the
		// first rejected request.
		metrics.WebhookRejectedRequestsTotal.WithLabelValues(path)
	}
	metrics.WebhookRejectedRequestsTotal.WithLabelValues(unknownWebhook)
	// Both muxes are passed in: a DefaultServer only creates its own mux on
	// the first Register or Start.
	s.handlers = webhook.NewServer(webhook.Options{WebhookMux: s.handlerMux})
	s.front.HandleFunc("/", s.serveSecretPath)
	opts.WebhookMux = s.front
	s.Server = webhook.NewServer(opts)
	return s
}

// Register marks hook as served at path followed by /<the secret of path>.
// Like controller-runtime's server for a path registered twice, it panics
// when path has no secret: no webhook may be served without one.
func (s *SecretPathServer) Register(path string, hook http.Handler) {
	if _, ok := s.secrets[path]; !ok {
		panic(fmt.Sprintf("webhook path %q has no webhook path secret", path))
	}
	s.handlers.Register(path, hook)
}

// WebhookMux returns the mux that holds the webhooks under their plain path.
// A handler added to it is only reached through a path that has a secret,
// followed by that secret.
func (s *SecretPathServer) WebhookMux() *http.ServeMux {
	return s.handlerMux
}

// serveSecretPath serves a request at its path without the last segment when
// that path has a secret and the last segment is that secret, and answers
// 404 otherwise. It logs nothing, and the 404 body never echoes the path.
// (The front mux first redirects a path that isn't clean, such as one with
// "//", to its clean form, so that only repeats what the caller sent.)
func (s *SecretPathServer) serveSecretPath(w http.ResponseWriter, r *http.Request) {
	if i := strings.LastIndexByte(r.URL.Path, '/'); i > 0 {
		secret, ok := s.secrets[r.URL.Path[:i]]
		if ok && subtle.ConstantTimeCompare([]byte(r.URL.Path[i+1:]), secret) == 1 {
			plain := *r.URL
			plain.Path, plain.RawPath = r.URL.Path[:i], ""
			r2 := r.Clone(r.Context())
			r2.URL = &plain
			r2.RequestURI = plain.RequestURI()
			s.handlerMux.ServeHTTP(w, r2)
			return
		}
	}
	metrics.WebhookRejectedRequestsTotal.WithLabelValues(s.rejectedWebhook(r.URL.Path)).Inc()
	http.NotFound(w, r)
}

// rejectedWebhook returns the webhook path that a rejected request was meant
// for, or "unknown". A request counts toward a webhook only when its path is
// that webhook's path followed by a segment shaped like a secret, which is
// what a webhook configuration with another secret sends; a bare webhook
// path, such as a probe's, or any other path counts as unknown. So the label
// only ever holds a path that has a secret, never what the caller sent.
func (s *SecretPathServer) rejectedWebhook(path string) string {
	i := strings.LastIndexByte(path, '/')
	if i <= 0 {
		return unknownWebhook
	}
	if _, ok := s.secrets[path[:i]]; ok && ValidateWebhookPathSecret(path[i+1:]) == nil {
		return path[:i]
	}
	return unknownWebhook
}
