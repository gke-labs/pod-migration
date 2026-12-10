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
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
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

// DefaultWebhookPathSecretReloadInterval is how often the controller checks
// the secret files for updates.
const DefaultWebhookPathSecretReloadInterval = 5 * time.Second

// DefaultWebhookPathSecretGracePeriod is how long the controller keeps
// accepting the previous secret after reloading a new secret.
const DefaultWebhookPathSecretGracePeriod = 10 * time.Minute

// MaxWebhookPathSecretGracePeriod is the maximum grace period accepted for
// previous webhook path secrets.
const MaxWebhookPathSecretGracePeriod = 1 * time.Hour

var webhookPathSecretChars = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

// ValidateWebhookPathSecretReload checks the reload interval and grace period durations.
func ValidateWebhookPathSecretReload(interval, gracePeriod time.Duration) error {
	if interval < 0 {
		return errors.New("webhook path secret reload interval cannot be negative")
	}
	if interval > 0 && interval < time.Second {
		return errors.New("webhook path secret reload interval must be at least 1s (or 0 to disable periodic reload)")
	}
	if gracePeriod < 0 {
		return errors.New("webhook path secret grace period cannot be negative")
	}
	if gracePeriod > MaxWebhookPathSecretGracePeriod {
		return fmt.Errorf("webhook path secret grace period %v out of range [0s, %v]", gracePeriod, MaxWebhookPathSecretGracePeriod)
	}
	return nil
}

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
//
// SecretPathServer supports dynamic reloading of the secret files without
// restarting the controller. When a new secret is reloaded, the previous secret
// remains accepted for a grace period so ongoing requests and asynchronous
// webhook configuration updates succeed without 404s.
type SecretPathServer struct {
	// Server serves on the network. Its mux only routes every request to
	// serveSecretPath.
	webhook.Server

	front      *http.ServeMux
	handlers   webhook.Server
	handlerMux *http.ServeMux

	mu                   sync.RWMutex
	secrets              map[string][]byte
	previousSecrets      map[string][]byte
	previousSecretsUntil map[string]time.Time

	evictionFile   string
	mutatingFile   string
	reloadInterval time.Duration
	gracePeriod    time.Duration
	log            logr.Logger

	lastReloadErr    string
	lastReloadErrLog time.Time
	reloaderActive   atomic.Int32
}

// NewSecretPathServer returns a SecretPathServer that serves on opts (its
// WebhookMux is replaced) and serves the webhook at each path in secrets only
// at that path followed by /<its secret>. Like Register, it panics on a secret
// that ValidateWebhookPathSecret rejects: callers check secrets first.
func NewSecretPathServer(opts webhook.Options, secrets map[string]string) *SecretPathServer {
	s := &SecretPathServer{
		front:                http.NewServeMux(),
		handlerMux:           http.NewServeMux(),
		secrets:              make(map[string][]byte, len(secrets)),
		previousSecrets:      make(map[string][]byte),
		previousSecretsUntil: make(map[string]time.Time),
		log:                  logr.Discard(),
	}
	for path, secret := range secrets {
		if err := ValidateWebhookPathSecret(secret); err != nil {
			panic(fmt.Sprintf("the secret of webhook path %q %v", path, err))
		}
		s.secrets[path] = []byte(secret)
		// Each webhook's series starts at 0, so that increase() sees the
		// first rejected or previous-secret request.
		metrics.WebhookRejectedRequestsTotal.WithLabelValues(path)
		metrics.WebhookPreviousSecretRequestsTotal.WithLabelValues(path)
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

// EnableReload enables periodic reloading of evictionFile and mutatingFile
// every interval. When a secret changes, the server adopts it and keeps the
// replaced secret active until time.Now().Add(gracePeriod).
func (s *SecretPathServer) EnableReload(evictionFile, mutatingFile string, interval, gracePeriod time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evictionFile = evictionFile
	s.mutatingFile = mutatingFile
	s.reloadInterval = interval
	s.gracePeriod = gracePeriod
}

// SetLogger sets the logger used for secret reloading events.
func (s *SecretPathServer) SetLogger(log logr.Logger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = log
}

// Start starts the background secret reloader if configured, then runs the webhook server
// until ctx is done.
func (s *SecretPathServer) Start(ctx context.Context) error {
	s.mu.RLock()
	hasReload := (s.evictionFile != "" || s.mutatingFile != "") && s.reloadInterval > 0
	s.mu.RUnlock()

	if !hasReload {
		return s.Server.Start(ctx)
	}

	reloadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		close(started)
		s.runReloader(reloadCtx)
	}()
	<-started

	err := s.Server.Start(ctx)
	cancel()
	<-done
	return err
}

// isReloaderActive reports whether the periodic reloader loop is currently running.
// Used in tests to verify that Start waits for clean reloader shutdown.
func (s *SecretPathServer) isReloaderActive() bool {
	return s.reloaderActive.Load() > 0
}

func (s *SecretPathServer) runReloader(ctx context.Context) {
	s.reloaderActive.Add(1)
	defer s.reloaderActive.Add(-1)

	s.mu.RLock()
	interval := s.reloadInterval
	s.mu.RUnlock()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = s.Reload()
		}
	}
}

// Reload re-reads the eviction and mutating secret files. If any secret has changed
// and passes validation (including that eviction and mutating remain distinct,
// both currently and across grace-period secrets), it is swapped in as the active
// secret and the previous secret is kept valid until time.Now().Add(gracePeriod).
// If reading or validation fails, an error is returned and the current secrets
// remain active. Returns whether any secret changed.
func (s *SecretPathServer) Reload() (bool, error) {
	s.mu.RLock()
	ef := s.evictionFile
	mf := s.mutatingFile
	grace := s.gracePeriod
	log := s.log
	s.mu.RUnlock()

	if ef == "" && mf == "" {
		return false, nil
	}

	newSecrets, err := LoadWebhookPathSecrets(ef, mf)
	if err != nil {
		s.logReloadError(log, err)
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()

	// Check that candidate secrets active after this reload never overlap
	// between eviction and mutating webhooks (current or grace-period).
	newEviction := []byte(newSecrets[EvictionPath])
	newMutating := []byte(newSecrets[SchedulingGatePath])

	currEviction := s.secrets[EvictionPath]
	currMutating := s.secrets[SchedulingGatePath]

	var evictionCandidates [][]byte
	evictionCandidates = append(evictionCandidates, newEviction)
	if subtle.ConstantTimeCompare(newEviction, currEviction) != 1 {
		if grace > 0 && len(currEviction) > 0 {
			evictionCandidates = append(evictionCandidates, currEviction)
		}
	} else if prev, ok := s.previousSecrets[EvictionPath]; ok && len(prev) > 0 && now.Before(s.previousSecretsUntil[EvictionPath]) {
		evictionCandidates = append(evictionCandidates, prev)
	}

	var mutatingCandidates [][]byte
	mutatingCandidates = append(mutatingCandidates, newMutating)
	if subtle.ConstantTimeCompare(newMutating, currMutating) != 1 {
		if grace > 0 && len(currMutating) > 0 {
			mutatingCandidates = append(mutatingCandidates, currMutating)
		}
	} else if prev, ok := s.previousSecrets[SchedulingGatePath]; ok && len(prev) > 0 && now.Before(s.previousSecretsUntil[SchedulingGatePath]) {
		mutatingCandidates = append(mutatingCandidates, prev)
	}

	for _, ec := range evictionCandidates {
		for _, mc := range mutatingCandidates {
			if subtle.ConstantTimeCompare(ec, mc) == 1 {
				err := errors.New("cannot reload webhook path secrets: eviction and mutating secrets overlap with current or grace-period secrets; keeping active secrets")
				s.recordReloadErrorLocked(log, err)
				return false, err
			}
		}
	}

	changed := false
	for path, newSec := range newSecrets {
		newSecBytes := []byte(newSec)
		current := s.secrets[path]
		if subtle.ConstantTimeCompare(newSecBytes, current) == 1 {
			continue
		}
		changed = true
		s.previousSecrets[path] = current
		if grace > 0 {
			s.previousSecretsUntil[path] = now.Add(grace)
		} else {
			delete(s.previousSecretsUntil, path)
		}
		s.secrets[path] = newSecBytes
	}

	s.lastReloadErr = ""
	if changed {
		log.Info("reloaded webhook path secrets from file", "gracePeriod", grace)
	}
	return changed, nil
}

func (s *SecretPathServer) logReloadError(log logr.Logger, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordReloadErrorLocked(log, err)
}

func (s *SecretPathServer) recordReloadErrorLocked(log logr.Logger, err error) {
	now := time.Now()
	msg := err.Error()
	if msg != s.lastReloadErr || now.Sub(s.lastReloadErrLog) >= time.Minute {
		s.lastReloadErr = msg
		s.lastReloadErrLog = now
		log.Error(err, "failed to reload webhook path secrets from file; keeping active secrets")
	}
}

// activeSecrets returns the active secret and, if in a grace period, the previous
// secret and its expiration time for path. Used for testing and diagnostics.
func (s *SecretPathServer) activeSecrets(path string) (current string, previous string, previousExpiresAt time.Time) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	current = string(s.secrets[path])
	prev := s.previousSecrets[path]
	until := s.previousSecretsUntil[path]
	if len(prev) > 0 && time.Now().Before(until) {
		previous = string(prev)
		previousExpiresAt = until
	}
	return current, previous, previousExpiresAt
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
// that path has a secret and the last segment matches either the active secret
// or a previous secret still within its grace period, and answers 404 otherwise.
// It logs nothing, and the 404 body never echoes the path. (The front mux first
// redirects a path that isn't clean, such as one with "//", to its clean form,
// so that only repeats what the caller sent.)
func (s *SecretPathServer) serveSecretPath(w http.ResponseWriter, r *http.Request) {
	if i := strings.LastIndexByte(r.URL.Path, '/'); i > 0 {
		path := r.URL.Path[:i]
		candidate := []byte(r.URL.Path[i+1:])

		s.mu.RLock()
		secret, ok := s.secrets[path]
		prevSecret := s.previousSecrets[path]
		prevUntil := s.previousSecretsUntil[path]
		s.mu.RUnlock()

		if ok {
			match := subtle.ConstantTimeCompare(candidate, secret) == 1
			matchedPrev := false
			if !match && len(prevSecret) > 0 && time.Now().Before(prevUntil) {
				match = subtle.ConstantTimeCompare(candidate, prevSecret) == 1
				matchedPrev = match
			}
			if match {
				if matchedPrev {
					metrics.WebhookPreviousSecretRequestsTotal.WithLabelValues(path).Inc()
				}
				plain := *r.URL
				plain.Path, plain.RawPath = path, ""
				r2 := r.Clone(r.Context())
				r2.URL = &plain
				r2.RequestURI = plain.RequestURI()
				s.handlerMux.ServeHTTP(w, r2)
				return
			}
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
	prefix := path[:i]
	s.mu.RLock()
	_, ok := s.secrets[prefix]
	s.mu.RUnlock()
	if ok && ValidateWebhookPathSecret(path[i+1:]) == nil {
		return prefix
	}
	return unknownWebhook
}
