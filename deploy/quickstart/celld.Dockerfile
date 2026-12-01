# syntax=docker/dockerfile:1.7
# celld for the quickstart, from celld's published release binaries, plus
# esbuild so `celld deploy` can bundle the demo Worker inside a container.
# (celld's own image, ghcr.io/denoland/celld, is not anonymously pullable
# yet; once it is, CELLD_IMAGE can point the node at it.)
FROM debian:bookworm-20261104-slim
ARG TARGETARCH
ARG CELLD_VERSION=v0.6.3
ARG ESBUILD_VERSION=0.28.2
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/*
RUN set -eu; \
    case "$TARGETARCH" in \
      arm64) celld_arch=aarch64; celld_sha=6d617cdf9f049e43ca6a4e37c4cce5d8e35395c8e86b371c984d32ba7d803bf5; \
             es_arch=arm64; es_sha=a96dbfa41d3ef5dbd1ef22b1c10d5187be9267e86093a870f06402a7ec931596 ;; \
      amd64) celld_arch=x86_64; celld_sha=5084a083472cf036551a7eac63fa24d22bb9a56323c517f63205724c12783047; \
             es_arch=x64; es_sha=9573bb2233aab0f9ea7647d5cca9726113cc1768de61d66b17267f4db84488f6 ;; \
      *) echo "unsupported arch $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    # The checksums belong to celld v0.6.3 and esbuild 0.28.2: bump them together.
    curl -fsSLo /tmp/celld.gz "https://github.com/denoland/celld/releases/download/${CELLD_VERSION}/celld-${celld_arch}-unknown-linux-gnu.gz"; \
    echo "${celld_sha}  /tmp/celld.gz" | sha256sum -c -; \
    gunzip -c /tmp/celld.gz > /usr/local/bin/celld; chmod 755 /usr/local/bin/celld; \
    curl -fsSLo /tmp/esbuild.tgz "https://registry.npmjs.org/@esbuild/linux-${es_arch}/-/linux-${es_arch}-${ESBUILD_VERSION}.tgz"; \
    echo "${es_sha}  /tmp/esbuild.tgz" | sha256sum -c -; \
    tar -xzf /tmp/esbuild.tgz -C /tmp package/bin/esbuild; \
    install -m 755 /tmp/package/bin/esbuild /usr/local/bin/esbuild; \
    rm -rf /tmp/celld.gz /tmp/esbuild.tgz /tmp/package; \
    celld --version; esbuild --version
RUN useradd --system --uid 10001 --user-group --create-home --shell /usr/sbin/nologin celld && \
    mkdir -p /var/lib/celld && chown celld:celld /var/lib/celld
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/celld"]
