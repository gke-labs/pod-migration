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

package main

import (
	"crypto/tls"
	"slices"
	"testing"
)

// TestWebhookServerOptionsServeHTTP1Only checks that the webhook server's TLS
// options replace controller-runtime's default protocol list, h2, with
// http/1.1, as the controller's webhook server does.
func TestWebhookServerOptionsServeHTTP1Only(t *testing.T) {
	opts := webhookServerOptions("/certs")
	if opts.Port != 9443 || opts.CertDir != "/certs" {
		t.Errorf("webhook server on port %d with certificates in %q, want 9443 and /certs", opts.Port, opts.CertDir)
	}
	cfg := &tls.Config{NextProtos: []string{"h2"}} // controller-runtime's default
	for _, opt := range opts.TLSOpts {
		opt(cfg)
	}
	if !slices.Equal(cfg.NextProtos, []string{"http/1.1"}) {
		t.Errorf("webhook server offers %q, want only http/1.1", cfg.NextProtos)
	}
}
