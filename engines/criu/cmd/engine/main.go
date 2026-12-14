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
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine"
	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
)

var scheme = runtime.NewScheme()

// preflightTimeout bounds the startup checks' reads of the API server.
const preflightTimeout = 30 * time.Second

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
}

// webhookServerOptions returns the webhook server's options: port 9443, the
// serving certificate in certDir, and HTTP/1.1 only, as in the kubebuilder
// scaffold. The API server already calls webhooks over HTTP/1.1, so the
// server doesn't need to offer HTTP/2.
func webhookServerOptions(certDir string) webhook.Options {
	return webhook.Options{
		Port:    9443,
		CertDir: certDir,
		TLSOpts: []func(*tls.Config){func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		}},
	}
}

// newWebhookServer constructs the manager's webhook server: a SecretPathServer
// that serves only at paths ending with /<secret>, with HTTP/1.1 on port 9443
// and certificates from certDir.
func newWebhookServer(certDir string, secret string) webhook.Server {
	return psengine.NewSecretPathServer(webhookServerOptions(certDir), secret)
}

func main() {
	var metricsAddr, probeAddr string
	var leaderElect bool
	var enableWebhooks bool
	var webhookCertDir string
	var webhookPathSecretFile string
	var holderImage string
	var apiGroup string
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var archiveGCGiveUp time.Duration

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics endpoint bind address")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe bind address")
	flag.BoolVar(&leaderElect, "leader-elect", true, "enable leader election for the engine controller manager")
	flag.BoolVar(&enableWebhooks, "enable-webhooks", true, "serve the /psengine-restore-inject admission webhook on :9443")
	flag.StringVar(&webhookCertDir, "webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs", "TLS cert directory for the webhook server")
	flag.StringVar(&webhookPathSecretFile, "webhook-path-secret-file", "", "file that holds the webhook path secret. /psengine-restore-inject is served only at its path followed by /<secret>, and any other path answers 404. Required when --enable-webhooks is true")
	flag.StringVar(&holderImage, "holder-image", os.Getenv("HOLDER_IMAGE"), "placeholder container image injected into gated replacement pods")
	flag.StringVar(&apiGroup, "api-group", contract.DefaultGroup, "API group of the snapshot engine CRDs this engine serves; the restore-order annotation is <group>/ps-name. The node agent's --api-group and the installed CRDs must use the same group")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 50, "Kubernetes API client QPS limit")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 100, "Kubernetes API client burst limit")
	flag.DurationVar(&archiveGCGiveUp, "archive-gc-give-up", psengine.DefaultArchiveGCGiveUpAfter, "how long after its first failed attempt the engine keeps retrying to delete a deleted PodSnapshot's archive from the bucket; then it removes its finalizer, leaves the archive behind and records an ArchiveDeleteAbandoned event")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	log := ctrl.Log.WithName("setup")

	if err := contract.SetGroup(apiGroup); err != nil {
		log.Error(err, "invalid --api-group")
		os.Exit(1)
	}
	log.Info("serving the snapshot engine API", "group", contract.Group, "restoreAnnotation", contract.AnnotationPSName)

	if enableWebhooks && holderImage == "" {
		log.Error(fmt.Errorf("--holder-image (or HOLDER_IMAGE) is required when --enable-webhooks is true"), "missing holder image")
		os.Exit(1)
	}

	var webhookPathSecret string
	if enableWebhooks {
		var err error
		webhookPathSecret, err = psengine.LoadWebhookPathSecret(webhookPathSecretFile)
		if err != nil {
			log.Error(err, "unable to load the webhook path secret")
			os.Exit(1)
		}
	}

	mgrOpts := ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "psengine.pod-migrate.io",
	}
	if enableWebhooks {
		mgrOpts.WebhookServer = newWebhookServer(webhookCertDir, webhookPathSecret)
	}

	cfg := ctrl.GetConfigOrDie()
	cfg.QPS = float32(kubeAPIQPS)
	cfg.Burst = kubeAPIBurst
	mgr, err := ctrl.NewManager(cfg, mgrOpts)
	if err != nil {
		log.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// Preflight: refuse to start if the contract CRDs of --api-group are
	// missing or owned by another provider (such as when --api-group is set to
	// podsnapshot.gke.io on a cluster where the managed GKE Pod Snapshots addon
	// owns those CRDs). It runs before the manager starts: the manager starts
	// the webhook server ahead of leader-elected runnables, so a check run as a
	// runnable would let the webhook serve first.
	preflightCtx, cancelPreflight := context.WithTimeout(context.Background(), preflightTimeout)
	err = psengine.Preflight(preflightCtx, mgr.GetAPIReader())
	cancelPreflight()
	if err != nil {
		log.Error(err, "psengine preflight failed")
		os.Exit(1)
	}

	gcsStore := psengine.NewGCSStore()
	if err := (&psengine.PSPReconciler{
		Client: mgr.GetClient(),
		Probe:  psengine.NewGCSProber(gcsStore),
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "unable to set up psengine PSP reconciler")
		os.Exit(1)
	}
	if err := (&psengine.PSMTReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Recorder:  mgr.GetEventRecorderFor("psengine-psmt"),
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "unable to set up psengine PSMT reconciler")
		os.Exit(1)
	}

	if archiveGCGiveUp <= 0 {
		log.Error(fmt.Errorf("--archive-gc-give-up must be more than 0, got %v", archiveGCGiveUp), "invalid flag")
		os.Exit(1)
	}
	if err := (&psengine.ArchiveGCReconciler{
		Client:      mgr.GetClient(),
		Store:       gcsStore,
		Recorder:    mgr.GetEventRecorderFor("psengine-archive-gc"),
		GiveUpAfter: archiveGCGiveUp,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "unable to set up psengine archive GC")
		os.Exit(1)
	}

	if enableWebhooks {
		dec := admission.NewDecoder(mgr.GetScheme())
		ws := mgr.GetWebhookServer()
		ws.Register("/psengine-restore-inject", &webhook.Admission{
			Handler: &psengine.RestoreInjector{
				Decoder:     dec,
				HolderImage: holderImage,
				Reader:      mgr.GetAPIReader(),
			},
		})
		log.Info("registered /psengine-restore-inject webhook", "certDir", webhookCertDir, "holderImage", holderImage)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		os.Exit(1)
	}
	log.Info("starting criu-snapshot-engine manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "manager exited")
		os.Exit(1)
	}
}
