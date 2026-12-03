# syntax=docker/dockerfile:1.12.0

# The image does not build absctl: it copies the binary that `make buildx` (or the release
# pipeline) already built into dist/, so this image and Dockerfile.ubi ship the same binary.
# Build the binary first, or use `make docker-build`.

# Pinned to the Alpine 3.24 release line: the `3.24` tag always resolves to the
# newest 3.24.x patch release, so rebuilds pick up fixes without jumping to 3.25.
# The registry is spelled out so Dependabot can track the image.
FROM docker.io/alpine:3.24

ARG TARGETOS
ARG TARGETARCH

# Pick up package fixes published since the base image was built.
RUN apk upgrade --no-cache

# adduser and addgroup are provided by busybox (no shadow package needed)
RUN addgroup -g 65532 -S abtgroup && \
    adduser -S -u 65532 -G abtgroup -h /home/abtuser abtuser

# Owned by root so the runtime user cannot replace its own binary.
COPY --chown=0:0 --chmod=0755 \
    dist/absctl_${TARGETOS}_${TARGETARCH} \
    /usr/bin/absctl

# Run absctl by default. A leading "absctl" argument is dropped so the documented
# `docker run <image> absctl backup ...` form keeps working.
COPY --chmod=0755 <<-'EOF' /usr/local/bin/docker-entrypoint.sh
	#!/bin/sh
	case "$1" in
	    absctl|/usr/bin/absctl) shift ;;
	esac
	exec /usr/bin/absctl "$@"
EOF

USER abtuser

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["--help"]
