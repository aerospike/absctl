group default {
  targets = [
    "absctl",
    "absctl-ubi"
  ]
}

variable CONTEXT {
  default = null
}

variable LATEST {
  default = false
}

variable TAG {
  default = ""
}

variable GIT_BRANCH {
  default = null
}

variable GIT_COMMIT_SHA {
  default = null
}

variable VERSION {
  default = null
}

variable ISO8601 {
  default = null
}

variable REPO {
  default = "aerospike/absctl"
}

variable PLATFORMS {
  default = "linux/amd64,linux/arm64"
}

variable CACHE_FROM {
  default = ""
}

variable CACHE_TO {
  default = ""
}

variable OUTPUT {
  default = "type=image,push=true"
}

function norm {
  params = [value]

  result = value == null || value == "" ? [] : length(regexall(" ", value)) > 0 ? split(" ", value) : [value]
}

# suffix tells the image variants apart: "" for Alpine, "-ubi" for UBI.
function tags {
  params = [service, suffix]
  result = LATEST == true ? [
    "${REPO}/${service}:${TAG}${suffix}",
    "${REPO}/${service}:latest${suffix}"
  ] : ["${REPO}/${service}:${TAG}${suffix}"]
}

target absctl {
  labels = {
    "org.opencontainers.image.title"         = "Aerospike Backup CLI"
    "org.opencontainers.image.description"   = "Command-line tool for backing up and restoring Aerospike data"
    "org.opencontainers.image.documentation" = "https://github.com/aerospike/absctl?tab=readme-ov-file#absctl"
    "org.opencontainers.image.base.name"     = "docker.io/alpine:3.23"
    "org.opencontainers.image.source"        = "https://github.com/aerospike/absctl/tree/${GIT_BRANCH}"
    "org.opencontainers.image.vendor"        = "Aerospike"
    "org.opencontainers.image.version"       = "${VERSION}"
    "org.opencontainers.image.url"           = "https://github.com/aerospike/absctl"
    "org.opencontainers.image.licenses"      = "Apache-2.0"
    "org.opencontainers.image.revision"      = "${GIT_COMMIT_SHA}"
    "org.opencontainers.image.created"       = "${ISO8601}"
  }

  context    = "${CONTEXT}"
  dockerfile = "Dockerfile"
  platforms  = split(",", replace("${PLATFORMS}", " ", ","))
  cache-to   = norm("${CACHE_TO}")
  cache-from = norm("${CACHE_FROM}")

  tags   = tags("absctl", "")
  output = norm("${OUTPUT}")
}

# Same binary as the absctl target on a UBI base: the image documented for FIPS 140-3 mode.
target absctl-ubi {
  inherits = ["absctl"]

  labels = {
    "org.opencontainers.image.base.name" = "registry.access.redhat.com/ubi10/ubi-minimal:10.3-1796161733"
  }

  dockerfile = "Dockerfile.ubi"
  tags       = tags("absctl", "-ubi")

  # CACHE_TO names the Alpine image's cache; exporting to it as well would make the two targets
  # overwrite each other's cache, so the UBI image does not export one.
  cache-to = []
}
