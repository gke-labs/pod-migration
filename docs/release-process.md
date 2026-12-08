# Release Process

This document details the step-by-step procedure for cutting official releases of `pod-migration`, including the public container registry layout, one-time repository/registry permissions, automated publishing via [`.github/workflows/release.yaml`](../.github/workflows/release.yaml), post-release verification, and rollback/re-cut guidance.

---

## 1. Public Container Registry, Images & Tagging Policy

### 1.1 Canonical Container Registry & Image Coordinates

Release container images are published to **GitHub Container Registry (GHCR)** under `ghcr.io/gke-labs`. Canonical registry coordinates, image names, build contexts, and Dockerfiles are defined in [`tools/release/images.env`](../tools/release/images.env) and shared across all release scripts and workflows.

| Image | Canonical Reference (`linux/amd64`) | Build Context | Dockerfile |
| :--- | :--- | :--- | :--- |
| Controller Manager | `ghcr.io/gke-labs/pod-migration-controller:<VERSION>` | `controller` | [`controller/Dockerfile`](../controller/Dockerfile) |
| CRIU Engine Controller | `ghcr.io/gke-labs/pod-migration-criu-engine:<VERSION>` | `engines/criu` | [`engines/criu/build/engine/Dockerfile`](../engines/criu/build/engine/Dockerfile) |
| CRIU Node Agent | `ghcr.io/gke-labs/pod-migration-criu-agent:<VERSION>` | `engines/criu` | [`engines/criu/build/agent/Dockerfile`](../engines/criu/build/agent/Dockerfile) |
| CRIU Sandbox Holder | `ghcr.io/gke-labs/pod-migration-criu-holder:<VERSION>` | `engines/criu` | [`engines/criu/build/holder/Dockerfile`](../engines/criu/build/holder/Dockerfile) |

All four images carry standard OCI annotations (`org.opencontainers.image.title`, `org.opencontainers.image.source=https://github.com/gke-labs/pod-migration`, `org.opencontainers.image.version`, `org.opencontainers.image.revision`, and `org.opencontainers.image.created`). `pod-migration-controller` also embeds `Version`, `GitCommit`, and `BuildDate` via Go `LDFLAGS`.

### 1.2 Versioning & Tagging Policy

- **Semantic Versioning**: Release tags must match the SemVer regex enforced by [`tools/release/images.env`](../tools/release/images.env):
  ```text
  ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$
  ```
  Examples: `v0.1.0-alpha`, `v0.1.0-alpha.1`, `v0.1.0`.
- **Signed Annotated Tags**: Official release tags must be annotated and cryptographically signed (`git tag -s`), prefixed with `v`, and must point to a commit that is an ancestor of `origin/main` (enforced by `.github/workflows/release.yaml`).
- **Prerelease Semantics**:
  - Tags matching `-(alpha|beta|rc)([.0-9-]|$)` (such as `v0.1.0-alpha`) are automatically published as GitHub **Pre-releases** (`--prerelease`).
  - Pre-releases publish **only** the explicit `:<VERSION>` tag (for example `:v0.1.0-alpha`) and **never** update `:latest`.
  - Released install manifests (`controller-install.yaml`, `criu-engine-install.yaml`, `install.yaml`) pin every image to its immutable `@sha256:<digest>` recorded in `digests.txt`.

---

## 2. Prerequisites & One-Time Repository / Registry Setup

### 2.1 GitHub Actions Permissions & OIDC Trust

[`.github/workflows/release.yaml`](../.github/workflows/release.yaml) sets `permissions: {}` at the workflow level and grants least-privilege permissions per job:

| Job | Environment | Permissions | Purpose |
| :--- | :--- | :--- | :--- |
| `build-and-verify` | — | `contents: read` | Check out repository, enforce `origin/main` ancestry (on tag pushes), build images, verify `/THIRD_PARTY_NOTICES/`, extract agent package manifests. |
| `publish-and-sign` | `release` | `contents: read`, `packages: write`, `id-token: write` | Enforce fail-closed release/tag guards, push verified images to `ghcr.io/gke-labs` using `GITHUB_TOKEN`, and request GitHub OIDC tokens (`https://token.actions.githubusercontent.com`) for keyless Sigstore/Cosign signing and bundle generation. |
| `artifacts` | — | `contents: read` | Render digest-pinned install manifests (or `:<VERSION>` manifests on dry-run) and package GPL/LGPL corresponding sources. |
| `github-release` | `release` | `contents: write` | Create the GitHub Release (create-only; fails closed if the release already exists) and attach all 16 release assets. |

No long-lived signing keys or static registry passwords are required: Cosign signs images keylessly via GitHub Actions OIDC (Fulcio certificates + Rekor transparency log), and GHCR authentication uses the workflow's scoped `GITHUB_TOKEN`.

### 2.2 GitHub `release` Environment (One-Time Setup)

Both `publish-and-sign` and `github-release` target the `release` GitHub Environment. Before pushing the first `v*` tag, a repository admin must create and protect this environment (*Settings → Environments → New environment → `release`*):

- **Required reviewers**: Add designated release maintainers so publishing images and creating the GitHub Release each require explicit human approval.
- **Deployment branches and tags**: Restrict deployments to selected tags matching `v*`.

> [!WARNING]
> **Pre-create and protect the `release` environment before the first tag push.** If no `release` environment exists when `.github/workflows/release.yaml` runs, GitHub Actions automatically creates an **unprotected** `release` environment with no required reviewers and no tag restriction.

### 2.3 GHCR Package Visibility & Access (One-Time Setup)

1. Ensure GitHub Actions is allowed to publish packages for `gke-labs/pod-migration` (repository *Settings → Actions → General → Workflow permissions*).
2. After the first tag push completes `publish-and-sign` (during the `release` environment approval pause before `Create GitHub Release`), an org/repository admin must confirm in GitHub Packages (*Package settings*) for each of the four packages (`pod-migration-controller`, `pod-migration-criu-engine`, `pod-migration-criu-agent`, `pod-migration-criu-holder`) that:
   - Each package is linked to `gke-labs/pod-migration` (automatic via `org.opencontainers.image.source`) with **Write** access granted to `gke-labs/pod-migration` Actions.
   - Each package's visibility is set to **Public** so unauthenticated clusters can pull `ghcr.io/gke-labs/pod-migration-*` without pull secrets before the GitHub Release is published.

### 2.4 Tag Protection Ruleset (One-Time Setup)

Configure a GitHub Repository Tag Ruleset (*Settings → Rules → Rulesets → New tag ruleset*) targeting `v*` with:

- **Restrict creations**: Release maintainers / repository admins only.
- **Restrict updates** and **Restrict deletions**: Enabled, preventing force-updates or accidental deletion of published tags.

### 2.5 Release Owner Local Tooling

Release owners cutting and verifying a release need:

- `git` configured for tag signing (`git tag -s` with a GPG or SSH signing key registered on GitHub).
- `gh` (GitHub CLI) authenticated with `gke-labs/pod-migration` (for triggering dry-runs and monitoring workflow runs).
- `cosign` (`v3.x`, matching the workflow's `v3.1.6`) for post-release signature verification.
- `sha256sum` (Linux) or `shasum -a 256` (macOS) for checksum verification.
- `kubectl` for client-side manifest validation (`kubectl apply --dry-run=client`).

---

## 3. Pre-Release Quality & License Checks

Before rehearsing or cutting a release, verify that `main` is green in CI and that third-party license disclosures and pinned CRIU bundle versions are current.

### 3.1 Automated Quality Gates

```bash
# 1. Invariant governance gate (Lane 1 verification)
./verification-suite/verify_invariant_governance.sh --base origin/main

# 2. Apache-2.0 license header check
./verification-suite/verify_license_headers.sh

# 3. Unit test suites with race detection
(cd controller && go test -race ./...)
(cd engines/criu && go test -race ./...)

# 4. Static analysis
(cd controller && go vet ./...)
(cd engines/criu && go vet ./...)
```

### 3.2 Third-Party License & CRIU Pin Verification

1. Review [`docs/third-party-licenses.md`](third-party-licenses.md) against any newly introduced Go dependencies or base image updates.
2. Check whether the pinned Debian forky snapshot in [`engines/criu/build/agent/Dockerfile`](../engines/criu/build/agent/Dockerfile) needs a security update before release. To bump the pin:
   - Update the `debian:forky` digest and set `DEBIAN_SNAPSHOT` to the snapshot timestamp that image was built from:
     ```bash
     docker run --rm debian:forky@sha256:<digest> grep -m1 snapshot /etc/apt/sources.list.d/debian.sources
     ```
   - Build the CRIU stage from `engines/criu` and refresh [`engines/criu/build/agent/package-versions.lock`](../engines/criu/build/agent/package-versions.lock), then review the git diff:
     ```bash
     cd engines/criu
     docker run --rm "$(docker build -q --target criu -f build/agent/Dockerfile .)" \
       cat /bundle/licenses/package-versions.txt > build/agent/package-versions.lock
     ```
   - If the bundled libraries changed, update [`docs/third-party-licenses.md`](third-party-licenses.md) accordingly.
   - Note: The CRIU stage fetches from `snapshot.debian.org`; if that service is unavailable, agent image builds and GPL source packaging cannot complete until it recovers.

---

## 4. Automated Release Runbook

All official releases are built, verified, signed, packaged, and published by [`.github/workflows/release.yaml`](../.github/workflows/release.yaml).

### 4.1 Step 1: Pre-Release Dry-Run (`workflow_dispatch`)

Always run a dry-run from `main` before pushing a release tag. Manual `workflow_dispatch` accepts only `version` and **always runs strictly as a dry-run**: it rehearses all four image builds, `/THIRD_PARTY_NOTICES/` verification, manifest rendering (with `:<VERSION>` image references rather than `@sha256:...` digests), and GPL/LGPL source packaging without pushing to GHCR, signing images, or creating a GitHub Release.

Trigger via the GitHub UI (**Actions → Release → Run workflow**, setting `version=v0.1.0-alpha`) or via `gh`:

```bash
VERSION="v0.1.0-alpha"
gh workflow run release.yaml \
  --repo gke-labs/pod-migration \
  --ref main \
  -f version="${VERSION}"
```

Monitor the run and inspect the uploaded `release-artifacts-${VERSION}` workflow artifact:

```bash
gh run list --repo gke-labs/pod-migration --workflow release.yaml --limit 5
gh run watch --repo gke-labs/pod-migration <RUN_ID>
```

Confirm that:
- All four `Build & Verify` matrix jobs pass (`tools/release/verify_notices.sh` succeeds on every image).
- `Publish & Sign Images` and `Create GitHub Release` are **skipped** (always skipped on `workflow_dispatch`).
- `Render Manifests & Package GPL Sources` passes and uploads `release-artifacts-${VERSION}` containing the `:<VERSION>`-tagged manifests (without digests) and `pod-migration-gpl-sources-${VERSION}.{tar.gz,manifest.txt,sha256}`.

### 4.2 Step 2: Cut and Push a Signed Release Tag

Once the dry-run passes and `main` is at the exact commit you intend to release:

```bash
VERSION="v0.1.0-alpha"

git fetch origin
git checkout main
git pull --ff-only origin main

# Create a signed, annotated tag
git tag -s "${VERSION}" -m "Release ${VERSION}"

# Verify the tag signature and target commit locally
git tag -v "${VERSION}"
git show --no-patch "${VERSION}"

# Push the tag to trigger .github/workflows/release.yaml
git push origin "${VERSION}"
```

### 4.3 Step 3: Monitor `.github/workflows/release.yaml` Gates

Pushing a `v*` tag triggers [`.github/workflows/release.yaml`](../.github/workflows/release.yaml) automatically. Watch the workflow run and approve the two `release` environment gates when prompted:

```bash
gh run list --repo gke-labs/pod-migration --workflow release.yaml --limit 5
gh run watch --repo gke-labs/pod-migration <RUN_ID>
```

The pipeline enforces four sequential stages with two manual `release` environment approval pauses:

1. **Build & Verify (`build-and-verify`, 4-image matrix)**:
   - Validates `VERSION` against `IMAGE_TAG_REGEX`, verifies the tagged commit is an ancestor of `origin/main` (`git merge-base --is-ancestor HEAD refs/remotes/origin/main`), and confirms each matrix entry matches [`tools/release/images.env`](../tools/release/images.env).
   - Builds each `linux/amd64` image with OCI labels (and Go version `LDFLAGS` for `pod-migration-controller`).
   - Runs [`tools/release/verify_notices.sh`](../tools/release/verify_notices.sh) (`--runtime docker`) to verify `/THIRD_PARTY_NOTICES/` in all four images plus `/opt/criu-bundle/licenses/` and runtime package manifests in `pod-migration-criu-agent`.
   - Extracts `package-versions.txt` and `runtime-package-versions.txt` from `pod-migration-criu-agent` for exact GPL/LGPL source matching.
   - Exports the verified image tarballs as short-lived workflow artifacts (`image-<name>`, retained for 1 day).
2. **Approval Pause #1 (`release` environment) → Publish & Sign Images (`publish-and-sign`)**:
   - A required reviewer approves the `release` environment deployment in GitHub Actions (**Review deployments → `release`**).
   - Re-verifies SemVer format and `origin/main` ancestry, and fails closed if a GitHub Release for `<VERSION>` or any `ghcr.io/gke-labs/<image>:<VERSION>` tag already exists.
   - Loads and pushes all four verified image tarballs to `ghcr.io/gke-labs/<image>:<VERSION>` and records immutable `@sha256:<digest>` references in `dist/digests.txt` and `dist/digests.txt.sha256`.
   - Signs all four immutable digests with keyless Cosign (GitHub OIDC) via [`tools/release/sign_images.sh`](../tools/release/sign_images.sh) (`--mode sign --digests-file dist/digests.txt --bundle-dir dist/cosign-bundles`), producing the four `*.sigstore.json` bundles and `dist/cosign-bundles.sha256`.
   - Immediately verifies all four signatures via `tools/release/sign_images.sh --mode verify` against issuer `https://token.actions.githubusercontent.com` and identity `^https://github\.com/gke-labs/pod-migration/\.github/workflows/release\.yaml@refs/tags/<VERSION>$`.
3. **Render Manifests & Package GPL Sources (`artifacts`)**:
   - Runs [`tools/release/render_manifests.sh`](../tools/release/render_manifests.sh) with `--digests-file dist/digests.txt` to produce digest-pinned `controller-install.yaml`, `criu-engine-install.yaml`, `install.yaml`, and their `.sha256` checksums.
   - Runs [`tools/release/package_gpl_sources.sh`](../tools/release/package_gpl_sources.sh) with the extracted `package-versions.txt` and `runtime-package-versions.txt` to produce the reproducible GPL/LGPL corresponding-source archive (`pod-migration-gpl-sources-<VERSION>.tar.gz`), manifest (`.manifest.txt`), and checksum (`.sha256`).
4. **Approval Pause #2 (`release` environment) → Create GitHub Release (`github-release`)**:
   - Before approving the second `release` environment deployment on a **first-time publish**, confirm all four GHCR packages (`pod-migration-controller`, `pod-migration-criu-engine`, `pod-migration-criu-agent`, `pod-migration-criu-holder`) are set to **Public** (see Section 2.3).
   - Once approved, `github-release` fails closed if a release for `<VERSION>` already exists, verifies all **16** release assets exist and are non-empty, marks `-(alpha|beta|rc)` tags as `--prerelease`, generates release notes with the digest list, Cosign verification command, manifest inventory, and GPL/LGPL source availability section, and creates the GitHub Release with:
     - `controller-install.yaml` and `controller-install.yaml.sha256`
     - `criu-engine-install.yaml` and `criu-engine-install.yaml.sha256`
     - `install.yaml` and `install.yaml.sha256`
     - `digests.txt` and `digests.txt.sha256`
     - `cosign-bundles.sha256`
     - `pod-migration-controller.sigstore.json`
     - `pod-migration-criu-engine.sigstore.json`
     - `pod-migration-criu-agent.sigstore.json`
     - `pod-migration-criu-holder.sigstore.json`
     - `pod-migration-gpl-sources-<VERSION>.tar.gz`
     - `pod-migration-gpl-sources-<VERSION>.manifest.txt`
     - `pod-migration-gpl-sources-<VERSION>.sha256`

### 4.4 Step 4: Post-Release Verification

After `Create GitHub Release` succeeds, run the following verification checks from a clean directory:

#### 1. Download All 16 Release Assets & Verify SHA-256 Checksums

```bash
VERSION="v0.1.0-alpha"
BASE="https://github.com/gke-labs/pod-migration/releases/download/${VERSION}"
mkdir -p "/tmp/verify-${VERSION}" && cd "/tmp/verify-${VERSION}"

for f in \
  controller-install.yaml controller-install.yaml.sha256 \
  criu-engine-install.yaml criu-engine-install.yaml.sha256 \
  install.yaml install.yaml.sha256 \
  digests.txt digests.txt.sha256 \
  cosign-bundles.sha256 \
  pod-migration-controller.sigstore.json \
  pod-migration-criu-engine.sigstore.json \
  pod-migration-criu-agent.sigstore.json \
  pod-migration-criu-holder.sigstore.json \
  "pod-migration-gpl-sources-${VERSION}.tar.gz" \
  "pod-migration-gpl-sources-${VERSION}.manifest.txt" \
  "pod-migration-gpl-sources-${VERSION}.sha256"; do
  curl -fsSLO "${BASE}/${f}"
done

# Verify all SHA-256 checksums (on macOS, replace `sha256sum -c` with `shasum -a 256 -c`)
sha256sum -c controller-install.yaml.sha256
sha256sum -c criu-engine-install.yaml.sha256
sha256sum -c install.yaml.sha256
sha256sum -c digests.txt.sha256
sha256sum -c cosign-bundles.sha256
sha256sum -c "pod-migration-gpl-sources-${VERSION}.sha256"

# Inspect the GPL/LGPL source archive manifest and contents
cat "pod-migration-gpl-sources-${VERSION}.manifest.txt"
tar -ztvf "pod-migration-gpl-sources-${VERSION}.tar.gz" | head -n 30
```

#### 2. Verify Cosign Signatures on All Four Images

**Recommended (from a repository checkout at the release tag):** Use [`tools/release/sign_images.sh`](../tools/release/sign_images.sh) with `--version`, which verifies all four canonical images, derives the exact anchored `release.yaml@refs/tags/<VERSION>` certificate identity regexp, and enforces `https://token.actions.githubusercontent.com` as the OIDC issuer:

```bash
VERSION="v0.1.0-alpha"
./tools/release/sign_images.sh \
  --mode verify \
  --version "${VERSION}" \
  --digests-file "/tmp/verify-${VERSION}/digests.txt"
```

**Standalone `cosign verify` (without a repository checkout):** Wrap the loop in a subshell with `set -euo pipefail` so a verification failure on an earlier image is never masked by a later image succeeding:

```bash
(
  set -euo pipefail
  VERSION="v0.1.0-alpha"
  ESCAPED_VERSION="${VERSION//./\\.}"

  while IFS= read -r image_digest; do
    cosign verify \
      --certificate-identity-regexp "^https://github\\.com/gke-labs/pod-migration/\\.github/workflows/release\\.yaml@refs/tags/${ESCAPED_VERSION}$" \
      --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
      "${image_digest}"
  done < "/tmp/verify-${VERSION}/digests.txt"
)
```

#### 3. Verify Rendered Install Manifests

Confirm that the released manifests pin all images to `ghcr.io/gke-labs/pod-migration-*@sha256:...` and parse cleanly with `kubectl`:

```bash
# Confirm digest-pinned image references in rendered manifests
grep -n 'ghcr.io/gke-labs/pod-migration-' controller-install.yaml criu-engine-install.yaml install.yaml

# Client-side manifest check (requires an active cluster with cert-manager CRDs)
kubectl apply --dry-run=client -f controller-install.yaml
kubectl apply --dry-run=client -f criu-engine-install.yaml
kubectl apply --dry-run=client -f install.yaml
```

Note that `criu-engine-install.yaml` and `install.yaml` intentionally retain the Workload Identity pool and identity provider placeholders, which operators substitute with their cluster values at deploy time, and `controller-install.yaml` and `install.yaml` retain the `<YOUR_EVICTION_WEBHOOK_PATH_SECRET>` and `<YOUR_MUTATING_WEBHOOK_PATH_SECRET>` placeholders, which operators fill in with `patches/fill-webhook-path-secrets.sh` (see [Step 3](../README.md#step-3-deploy-the-pod-migration-controller) and [Step 4](../README.md#step-4-deploy-the-criu-engine-tracks-b-and-c) in `README.md`). For end-to-end cluster install validation (Tracks A, B, and C), follow the Fresh Installation steps in [`README.md`](../README.md#fresh-installation).

#### 4. Lift the Alpha Release Freeze (First `v0.1.0-alpha` Cut Only)

Once `v0.1.0-alpha` is tagged and verified, set the repository variable `ALPHA_FREEZE` to `off` (see [`.github/workflows/release-freeze.yaml`](../.github/workflows/release-freeze.yaml)) so queued post-alpha pull requests can pass the `release-freeze` check.

---

## 5. Rollback & Re-Cut Guidance (Failed or Yanked Alpha Tags)

Published container image digests, Sigstore Rekor transparency log entries, and Git tags are treated as **immutable**. Never force-move a published SemVer tag to point at a different commit.

### 5.1 Failure Before Image Publishing (`build-and-verify` Fails)

If [`.github/workflows/release.yaml`](../.github/workflows/release.yaml) fails during `build-and-verify`, no images have been pushed to GHCR and no GitHub Release exists:

- **Preferred**: Fix the issue on `main` and cut the next prerelease tag (e.g., `v0.1.0-alpha.1`) so tag history remains strictly append-only.
- **Exception (unconsumed tag only)**: If the tag was never published to GHCR or GitHub Releases and no external consumer has referenced it, a repository admin may temporarily relax tag deletion protection, delete the remote tag (`git push origin :refs/tags/<VERSION>`), land the fix on `main`, and re-cut.

### 5.2 Failure During or After Image Publishing (`publish-and-sign`, `artifacts`, or `github-release` Fails)

Publishing is **create-only and fail-closed**: `publish-and-sign` refuses to overwrite any `ghcr.io/gke-labs/<image>:<VERSION>` tag that already exists in GHCR, and `github-release` refuses to overwrite an existing GitHub Release.

- **Partial `publish-and-sign` failure** (one or more images were pushed to GHCR before the job failed): Re-running `publish-and-sign` on the same tag will fail closed on the existing GHCR tag(s). Resolve the underlying cause and cut the next SemVer prerelease tag (e.g., `v0.1.0-alpha.1`).
- **Transient `artifacts` or `github-release` failure** (after `publish-and-sign` succeeded, e.g., temporary `snapshot.debian.org` or GitHub API outage, and no GitHub Release was created yet): Re-run the failed jobs in GitHub Actions (**Re-run failed jobs**) on the same tag within the **1-day** workflow artifact retention window (`agent-package-manifests` expires after 1 day). Once `artifacts` succeeds, `github-release` creates the release cleanly. If the 1-day retention window has expired or a partial GitHub Release already exists, cut the next prerelease tag.
- **Code or packaging bug**: Do **not** overwrite the tag. Land the fix on `main`, rehearse via `workflow_dispatch`, and cut a new SemVer prerelease tag (e.g., `v0.1.0-alpha.1` to supersede `v0.1.0-alpha`).

### 5.3 Yanking a Published Alpha Release

If a critical defect or security issue is found in an already-published alpha release:

1. **Cut a fixed replacement tag** (e.g., `v0.1.0-alpha.1`) following Section 4.
2. **Mark the bad GitHub Release as yanked**: Edit the bad release's title and description to include a prominent warning banner stating that the release is yanked/superseded and linking to the replacement release. Ensure it remains marked as a pre-release and not Latest.
3. **Preserve provenance**: Leave the Git tag and GHCR digests intact unless a security incident explicitly requires removing the container package versions from GHCR (which requires org/repository admin action in GitHub Packages).
4. **Cluster rollback**: Operators rolling back a cluster deployment should re-apply the previous known-good release's `controller-install.yaml` and `criu-engine-install.yaml` following the upgrade guidance in [`README.md`](../README.md#installation--upgrade-guide). Rolling back to a release that predates the webhook path secrets moves the webhooks back to their plain paths, with the same brief window of failed webhook calls as the upgrade.
