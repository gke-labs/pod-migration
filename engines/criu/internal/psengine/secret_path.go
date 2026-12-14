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

package psengine

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

// WebhookPathSecretPlaceholder stands for the webhook path secret in the
// install manifests until the operator replaces it.
const WebhookPathSecretPlaceholder = "<YOUR_WEBHOOK_PATH_SECRET>"

const unknownWebhook = "unknown"

// WebhookRejectedRequestsTotal counts requests to the engine webhook server that
// were answered 404. A request whose path is a webhook's path followed by
// another secret counts under that webhook's path; any other path, a webhook's
// bare path included, counts as "unknown". So the label never records what
// the caller sent.
var WebhookRejectedRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "pm_psengine_webhook_rejected_requests_total",
	Help: "Requests to the CRIU engine webhook server answered 404, by the webhook path they name when another secret follows it (unknown for any other path).",
}, []string{"webhook"})

func init() {
	metrics.Registry.MustRegister(WebhookRejectedRequestsTotal)
}

// The webhook path secret is 32 to 128 lowercase letters, digits and '-',
// starting and ending with a letter or digit: the API server only accepts a
// webhook path whose segments are DNS-1123 subdomains. `openssl rand -hex 32`
// makes one.
const (
	minWebhookPathSecretLen = 32
	maxWebhookPathSecretLen = 128
)

var webhookPathSecretChars = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

// LoadWebhookPathSecret reads the webhook path secret from file, without the
// whitespace around it, and checks it with ValidateWebhookPathSecret. Errors
// name the file but never include its content.
func LoadWebhookPathSecret(file string) (string, error) {
	if file == "" {
		return "", errors.New("--webhook-path-secret-file is required: the webhook is served only at its secret path")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("reading the webhook path secret: %w", err)
	}
	secret := strings.TrimSpace(string(data))
	if err := ValidateWebhookPathSecret(secret); err != nil {
		return "", fmt.Errorf("the webhook path secret in %s %w", file, err)
	}
	return secret, nil
}

// ValidateWebhookPathSecret returns why secret can't be the webhook path
// secret, or nil. The error never includes secret.
func ValidateWebhookPathSecret(secret string) error {
	switch {
	case secret == "":
		return errors.New("is empty")
	case strings.Contains(secret, "<YOUR_"):
		return fmt.Errorf("still holds the %s placeholder: fill in the install manifest with patches/fill-webhook-path-secrets.sh (see the install guide)", WebhookPathSecretPlaceholder)
	case len(secret) < minWebhookPathSecretLen || len(secret) > maxWebhookPathSecretLen:
		return fmt.Errorf("must be %d to %d characters long", minWebhookPathSecretLen, maxWebhookPathSecretLen)
	case !webhookPathSecretChars.MatchString(secret):
		return errors.New("may only contain lowercase letters, digits and '-', and must start and end with a letter or digit")
	}
	return nil
}

// SecretPathServer is a webhook.Server that serves each webhook registered on
// it only at <path>/<secret>, and answers 404 to every other path. The API
// server finds the secret in the webhook configurations, which only cluster
// administrators can read by default, so a caller that can merely reach the
// webhook port can't call the webhooks.
//
// The webhooks register on a second server, which is never started, under
// their plain path. controller-runtime logs each registered path and labels
// its webhook metrics with it, so the secret must never reach it.
type SecretPathServer struct {
	// Server serves on the network. Its mux only routes every request to
	// serveSecretPath.
	webhook.Server

	front      *http.ServeMux
	handlers   webhook.Server
	handlerMux *http.ServeMux
	secret     []byte
}

// NewSecretPathServer returns a SecretPathServer that serves on opts (its
// WebhookMux is replaced) and only at paths that end with /secret. Like
// Register, it panics on a secret that ValidateWebhookPathSecret rejects:
// callers check secrets first.
func NewSecretPathServer(opts webhook.Options, secret string) *SecretPathServer {
	if err := ValidateWebhookPathSecret(secret); err != nil {
		panic(fmt.Sprintf("the secret of webhook server %v", err))
	}
	s := &SecretPathServer{front: http.NewServeMux(), handlerMux: http.NewServeMux(), secret: []byte(secret)}
	// Both muxes are passed in: a DefaultServer only creates its own mux on
	// the first Register or Start.
	s.handlers = webhook.NewServer(webhook.Options{WebhookMux: s.handlerMux})
	s.front.HandleFunc("/", s.serveSecretPath)
	opts.WebhookMux = s.front
	s.Server = webhook.NewServer(opts)
	// Each webhook's series starts at 0, so that increase() sees the first rejected request.
	WebhookRejectedRequestsTotal.WithLabelValues("/psengine-restore-inject")
	WebhookRejectedRequestsTotal.WithLabelValues(unknownWebhook)
	return s
}

// Register marks hook as served at path followed by /<secret>.
func (s *SecretPathServer) Register(path string, hook http.Handler) {
	s.handlers.Register(path, hook)
}

// WebhookMux returns the mux that holds the webhooks under their plain path.
// It's only reached through a path that ends with the secret.
func (s *SecretPathServer) WebhookMux() *http.ServeMux {
	return s.handlerMux
}

// ServeHTTP routes requests through the front mux to serveSecretPath.
func (s *SecretPathServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.front.ServeHTTP(w, r)
}

// serveSecretPath answers 404 unless the request path ends with /<secret>,
// and otherwise serves it at the path without that last segment. It logs
// nothing, and the 404 body never echoes the path. (The front mux first
// redirects a path that isn't clean, such as one with "//", to its clean
// form, so that only repeats what the caller sent.)
func (s *SecretPathServer) serveSecretPath(w http.ResponseWriter, r *http.Request) {
	i := strings.LastIndexByte(r.URL.Path, '/')
	if i <= 0 || subtle.ConstantTimeCompare([]byte(r.URL.Path[i+1:]), s.secret) != 1 {
		WebhookRejectedRequestsTotal.WithLabelValues(s.rejectedWebhook(r.URL.Path)).Inc()
		http.NotFound(w, r)
		return
	}
	plain := *r.URL
	plain.Path, plain.RawPath = r.URL.Path[:i], ""
	r2 := r.Clone(r.Context())
	r2.URL = &plain
	r2.RequestURI = plain.RequestURI()
	s.handlerMux.ServeHTTP(w, r2)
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
	if path[:i] == "/psengine-restore-inject" && ValidateWebhookPathSecret(path[i+1:]) == nil {
		return path[:i]
	}
	return unknownWebhook
}
