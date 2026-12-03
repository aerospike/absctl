#!/bin/bash -e
WORKSPACE="$(git rev-parse --show-toplevel)"
REPO="aerospike/absctl"
TAG_LATEST=false
TAG=""
VERSION=""
CACHE_TO=""
CACHE_FROM=""
OUTPUT="type=image,push=true"
PLATFORMS="linux/amd64,linux/arm64"
BUILD_MODE="release"

POSITIONAL_ARGS=()

while [[ $# -gt 0 ]]; do
	case $1 in
	--repo)
		REPO="$2"
		shift
		shift
		;;
	--tag)
		TAG="$2"
		shift
		shift
		;;
	--tag-latest)
		TAG_LATEST="$2"
		shift
		;;
	--version)
		VERSION="$2"
		shift
		shift
		;;
	--platforms)
		PLATFORMS="$2"
		shift
		shift
		;;
	--registry)
		# Kept so existing callers do not fail: the base images name their registries in the
		# Dockerfiles, so the value is no longer used.
		echo "Warning: --registry is ignored; the Dockerfiles name the base image registries" >&2
		shift
		shift
		;;
	--cache-to)
		CACHE_TO="$2"
		shift
		shift
		;;
	--cache-from)
		CACHE_FROM="$2"
		shift
		shift
		;;
	--output)
		OUTPUT="$2"
		shift
		shift
		;;
	--build-mode)
		BUILD_MODE="$2"
		shift
		shift
		;;
	-*)
		echo "Unknown option $1"
		exit 1
		;;
	*)
		POSITIONAL_ARGS+=("$1")
		shift
		;;
	esac
done

if [[ "$BUILD_MODE" != "debug" && "$BUILD_MODE" != "release" ]]; then
	echo "BUILD_MODE must be 'debug' or 'release', got '$BUILD_MODE'"
	exit 1
fi

set -- "${POSITIONAL_ARGS[@]}"

docker login aerospike.jfrog.io -u "$DOCKER_USERNAME" -p "$DOCKER_PASSWORD"

# The images copy prebuilt binaries from dist/ (see Dockerfile), so build them first for every
# requested platform. PLATFORMS may be comma- or space-separated.
# VERSION is passed only when set: an empty value would override the Makefile's git-based default.
MAKE_ARGS=(ARCHS="${PLATFORMS//,/ }" BUILD_MODE="$BUILD_MODE")
if [[ -n "$VERSION" ]]; then
	MAKE_ARGS+=(VERSION="$VERSION")
fi
make -C "$WORKSPACE" buildx "${MAKE_ARGS[@]}"

PLATFORMS="$PLATFORMS" \
	TAG="$TAG" \
	REPO="$REPO" \
	CACHE_TO="$CACHE_TO" \
	CACHE_FROM="$CACHE_FROM" \
	OUTPUT="$OUTPUT" \
	LATEST="$TAG_LATEST" \
	GIT_BRANCH="$(git rev-parse --abbrev-ref HEAD)" \
	GIT_COMMIT_SHA="$(git rev-parse HEAD)" \
	VERSION="$VERSION" \
	ISO8601="$(LC_TIME=en_US.UTF-8 date "+%Y-%m-%dT%H:%M:%S%z")" \
	CONTEXT="$WORKSPACE" \
	docker buildx bake \
	--allow=fs.read="$WORKSPACE" \
	default \
	--progress plain \
	--file "$WORKSPACE/scripts/docker-bake.hcl"
