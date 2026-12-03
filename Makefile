SHELL = bash
NAME = absctl
WORKSPACE = $(shell pwd)
VERSION ?= $(shell git describe --tags --exact-match 2>/dev/null || git rev-parse --abbrev-ref HEAD)
MAINTAINER = "Aerospike <info@aerospike.com>"
DESCRIPTION = "Aerospike Backup Tools"
HOMEPAGE = "https://www.aerospike.com"
VENDOR = "Aerospike INC"
LICENSE = "Apache License 2.0"

GO ?= $(shell which go || echo "/usr/local/go/bin/go")
NFPM ?= $(shell which nfpm)
COMPOSE ?= docker compose -f docker-compose.test.yaml
OS ?= $(shell $(GO) env GOOS)
ARCH ?= $(shell $(GO) env GOARCH)
GIT_COMMIT:=$(shell git rev-parse --short HEAD)
BUILD_MODE ?= release

ifeq ($(filter debug release,$(BUILD_MODE)),)
$(error BUILD_MODE must be 'debug' or 'release', got '$(BUILD_MODE)')
endif

LDFLAGS_COMMON = \
-X 'main.appVersion=$(VERSION)' \
-X 'main.commitHash=$(GIT_COMMIT)' \
-X 'main.buildTime=$(shell date -u +'%Y-%m-%dT%H:%M:%SZ')'

# Go Cryptographic Module version linked into every build: the latest CMVP-certified one
# (v1.0.0, CMVP #5247). Keep in sync with GOFIPS140 in .goreleaser.yaml and
# certifiedModuleVersion in cmd/absctl/fips_test.go. Every PR runs test-fips and
# check-fips-pins; the release pipelines run scripts/check-fips-build.sh on the built binaries.
# FIPS 140-3 mode itself stays off by default, see the //go:debug directive in cmd/absctl/main.go.
GOFIPS140 := v1.0.0

GOBUILD_debug   = GOOS=$(OS) GOARCH=$(ARCH) CGO_ENABLED=0 GOFIPS140=$(GOFIPS140) $(GO) build -tags debug -gcflags "all=-N -l" -ldflags="$(LDFLAGS_COMMON)"
GOBUILD_release = GOOS=$(OS) GOARCH=$(ARCH) CGO_ENABLED=0 GOFIPS140=$(GOFIPS140) $(GO) build -trimpath -ldflags="-s -w $(LDFLAGS_COMMON)"

GOBUILD = $(GOBUILD_$(BUILD_MODE))
GOTEST = $(GO) test
NPROC := $(shell nproc 2>/dev/null || getconf _NPROCESSORS_ONLN)
ARCHS ?= linux/amd64 linux/arm64
PACKAGERS ?= deb rpm
IMAGE_TAG ?= test
IMAGE_REPO ?= aerospike/absctl
IMAGE_CACHE_FROM ?=
IMAGE_CACHE_TO ?=
IMAGE_OUTPUT ?= type=image,push=true
BINARY_NAME = absctl
TARGET_DIR = $(WORKSPACE)/dist
BIN_DIR = $(WORKSPACE)/bin
PACKAGE_DIR= $(WORKSPACE)/scripts/package
CMD_DIR = $(WORKSPACE)/cmd/absctl

PREFIX ?= /usr
BINDIR ?= $(PREFIX)/bin
DESTDIR ?=

# --- macOS installer -------------------------------------------------------
# The mac artifact is a .pkg rather than a bare binary or a tarball because
# Apple can only notarize and staple a container format: shared-workflows'
# sign-mac-artifacts codesigns a loose Mach-O but only sends .pkg/.dmg through
# notarytool, so anything else reaches users with a Gatekeeper prompt.
MAC_ARCH ?= $(ARCH)
MAC_PKG_ID ?= com.aerospike.absctl
# /usr/local/bin, not $(BINDIR): /usr/bin is SIP-protected and pkgbuild payloads
# cannot be installed there.
MAC_INSTALL_LOCATION ?= /usr/local/bin
# pkgbuild --version wants a bare dotted number; our tags carry a leading "v".
MAC_PKG_VERSION = $(patsubst v%,%,$(VERSION))
# Shipping name follows the other mac tools (aerospike-asadm-<version>-macos-<arch>.pkg),
# which spell amd64 the Apple way.
MAC_PKG_ARCH = $(if $(filter amd64,$(MAC_ARCH)),x86_64,$(MAC_ARCH))
MAC_PKG_ROOT = $(TARGET_DIR)/macos-pkgroot-$(MAC_ARCH)
MAC_PKG = $(TARGET_DIR)/$(NAME)-$(MAC_PKG_VERSION)-macos-$(MAC_PKG_ARCH).pkg


# Runs the unit tests. Tests that need a live Aerospike cluster, MinIO, Azurite
# or fake-gcs-server skip themselves; use test-integration to include them.
.PHONY: test
test:
	$(GOTEST) -parallel $(NPROC) -timeout=5m -count=1 -v ./...

# Runs the full suite, including the tests that need external services.
# Start them first with test-env-up.
.PHONY: test-integration
test-integration:
	ABSCTL_INTEGRATION=1 $(GOTEST) -parallel $(NPROC) -timeout=5m -count=1 -v ./...

# Checks that a build with the pinned GOFIPS140 links the certified Go Cryptographic Module
# version and keeps FIPS 140-3 mode off by default.
.PHONY: test-fips
test-fips:
	@test -n "$(GOFIPS140)" || { echo "GOFIPS140 must not be empty" >&2; exit 1; }
	CGO_ENABLED=0 GOFIPS140=$(GOFIPS140) $(GOTEST) -count=1 -v -run '^TestFIPSModuleVersion$$' ./cmd/absctl/

# Fails if .goreleaser.yaml pins a different Go Cryptographic Module version than this Makefile.
.PHONY: check-fips-pins
check-fips-pins:
	@grep -qE '^[[:space:]]*- GOFIPS140=$(subst .,\.,$(GOFIPS140))[[:space:]]*$$' .goreleaser.yaml || \
		{ echo "GOFIPS140 in .goreleaser.yaml does not match the Makefile ($(GOFIPS140))" >&2; exit 1; }

# Prints the pinned Go Cryptographic Module version for CI scripts.
.PHONY: print-gofips140
print-gofips140:
	@echo $(GOFIPS140)

# Starts the services the integration tests need and waits until they are ready.
# minio-init is run separately because `up --wait` treats a container that exits,
# even successfully, as a failure.
.PHONY: test-env-up
test-env-up:
	$(COMPOSE) up -d --wait
	$(COMPOSE) run --rm minio-init

# --profile init is needed for down to also clean up the minio-init container,
# since compose ignores services whose profile is not active.
.PHONY: test-env-down
test-env-down:
	$(COMPOSE) --profile init down -v

.PHONY: coverage
coverage:
	$(GOTEST) -parallel $(NPROC) -timeout=5m -count=1 ./... -coverprofile to_filter.cov -coverpkg ./...
	grep -v "test\|mocks" to_filter.cov > coverage.cov
	rm -f to_filter.cov
	$(GO) tool cover -func coverage.cov

.PHONY: clean
clean:
	rm -Rf $(BIN_DIR)
	rm -Rf $(TARGET_DIR)
	@find . -type f -name 'nfpm-linux-*.yaml' -exec rm -v {} +

# Build release locally.
.PHONY: release-test
release-test:
	@echo "Testing release with version $(VERSION)..."
	goreleaser build --snapshot

# Builds the Alpine image ($(IMAGE_TAG)) and the UBI image ($(IMAGE_TAG)-ubi) for the host
# platform. Both copy the same prebuilt dist/absctl_linux_<arch> binary, built here first.
.PHONY: docker-build
docker-build:
	$(MAKE) build OS=linux ARCH=$(ARCH)
	 DOCKER_BUILDKIT=1 docker build \
 	--progress=plain \
 	--tag $(IMAGE_REPO):$(IMAGE_TAG) \
 	--file $(WORKSPACE)/Dockerfile .
	 DOCKER_BUILDKIT=1 docker build \
 	--progress=plain \
 	--tag $(IMAGE_REPO):$(IMAGE_TAG)-ubi \
 	--file $(WORKSPACE)/Dockerfile.ubi .

.PHONY: docker-buildx
docker-buildx:
		cd ./scripts && ./docker-buildx.sh \
    	--repo $(IMAGE_REPO) \
    	--tag $(IMAGE_TAG) \
    	--version $(VERSION) \
    	--platforms "$(ARCHS)" \
    	--cache-to "$(IMAGE_CACHE_TO)" \
    	--cache-from "$(IMAGE_CACHE_FROM)" \
    	--output "$(IMAGE_OUTPUT)" \
    	--build-mode "$(BUILD_MODE)"

.PHONY: build
build:
	mkdir -p "$(TARGET_DIR)"
	@echo "Building $(BINARY_NAME) with version $(VERSION)..."
	$(GOBUILD) -o $(TARGET_DIR)/$(BINARY_NAME)_$(OS)_$(ARCH) $(CMD_DIR)

# Build for aerospike-tools
.PHONY: tools-build
tools-build:
	mkdir -p "$(BIN_DIR)"
	@echo "Building $(BINARY_NAME) for tools with version $(VERSION)..."
	$(GOBUILD) -o $(BIN_DIR)/$(BINARY_NAME) $(CMD_DIR)

.PHONY: buildx
buildx:
	@for arch in $(ARCHS); do \
  		OS=$$(echo $$arch | cut -d/ -f1); \
  		ARCH=$$(echo $$arch | cut -d/ -f2); \
  		OS=$$OS ARCH=$$ARCH $(MAKE) build; \
  	done

.PHONY: install
install: build
	install -d $(DESTDIR)$(BINDIR)
	install -m 755 $(TARGET_DIR)/$(BINARY_NAME)_$(OS)_$(ARCH) $(DESTDIR)$(BINDIR)/$(BINARY_NAME)

.PHONY: uninstall
uninstall:
	rm -f $(DESTDIR)$(BINDIR)/$(BINARY_NAME)

.PHONY: packages
packages: buildx
	@for arch in $(ARCHS); do \
  		OS=$$(echo $$arch | cut -d/ -f1); \
  		ARCH=$$(echo $$arch | cut -d/ -f2); \
		OS=$$OS ARCH=$$ARCH \
		NAME=$(NAME) \
		VERSION=$(VERSION) \
		WORKSPACE=$(WORKSPACE) \
		MAINTAINER=$(MAINTAINER) \
		DESCRIPTION=$(DESCRIPTION) \
		HOMEPAGE=$(HOMEPAGE) \
		VENDOR=$(VENDOR) \
		LICENSE=$(LICENSE) \
		BINARY_NAME=$(BINARY_NAME) \
		envsubst '$$OS $$ARCH $$NAME $$VERSION $$WORKSPACE $$MAINTAINER $$DESCRIPTION $$HOMEPAGE $$VENDOR $$LICENSE $$BINARY_NAME' \
		< $(PACKAGE_DIR)/nfpm.tmpl.yaml > $(PACKAGE_DIR)/nfpm-$$OS-$$ARCH.yaml; \
		for packager in $(PACKAGERS); do \
			$(NFPM) package \
			--config $(PACKAGE_DIR)/nfpm-$$OS-$$ARCH.yaml \
			--packager $$(echo $$packager) \
			--target $(TARGET_DIR); \
			done; \
  	done; \

# Builds the unsigned macOS installer for one architecture. Apple signing,
# notarization and stapling happen in CI (pre-release.yml -> sign-mac-packages),
# so what this produces is installable locally but not yet Gatekeeper-clean.
.PHONY: macos-pkg
macos-pkg:
	@[ "$$(uname -s)" = Darwin ] || { echo "macos-pkg needs pkgbuild, which only ships with macOS" >&2; exit 1; }
	$(MAKE) build OS=darwin ARCH=$(MAC_ARCH)
	rm -rf "$(MAC_PKG_ROOT)"
	install -d "$(MAC_PKG_ROOT)$(MAC_INSTALL_LOCATION)"
	install -m 755 "$(TARGET_DIR)/$(BINARY_NAME)_darwin_$(MAC_ARCH)" "$(MAC_PKG_ROOT)$(MAC_INSTALL_LOCATION)/$(BINARY_NAME)"
# Keep stray extended attributes (notably com.apple.quarantine, picked up by anything
# that was downloaded rather than built here) out of the payload. Not cosmetic:
# pkgbuild serializes xattrs as AppleDouble members and a quarantine flag that
# survives into the installed tree makes Gatekeeper reject the binary.
# com.apple.provenance is a restricted xattr and stays; it is metadata-only and the
# installer reassembles it onto the file rather than writing a "._absctl" sibling.
	xattr -cr "$(MAC_PKG_ROOT)"
	pkgbuild --root "$(MAC_PKG_ROOT)" \
		--identifier $(MAC_PKG_ID) \
		--version $(MAC_PKG_VERSION) \
		--install-location / \
		"$(MAC_PKG)"
	rm -rf "$(MAC_PKG_ROOT)"
	@echo "Built $(MAC_PKG)"

.PHONY: checksums
checksums:
	@find . -type f \
		\( -name '*.deb' -o -name '*.rpm' \) \
		-exec sh -c 'sha256sum "$$1" | cut -d" " -f1 > "$$1.sha256"' _ {} \;

.PHONY: vulnerability-scan
vulnerability-scan:
	snyk test --all-projects --policy-path=$(WORKSPACE)/.snyk --severity-threshold=high

.PHONY: vulnerability-scan-container
vulnerability-scan-container:
	snyk container test $(IMAGE_REPO):$(IMAGE_TAG) \
	--policy-path=$(WORKSPACE)/.snyk \
	--file=Dockerfile \
	--severity-threshold=high

.PHONY: docs-generate
docs-generate:
	@echo "Building documentation..."
	$(GO) run docs/docgen/main.go

.PHONY: api-generate
api-generate:
	@echo "Building ABS api client..."
	$(GO) generate ./...
