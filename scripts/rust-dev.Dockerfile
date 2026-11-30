# The toolchain scripts/cargo.sh runs in: celld's Rust version (celld's
# Dockerfile builds on rust:1.98.1-bookworm) plus the lint/format components.
FROM rust:1.98.1-bookworm
RUN rustup component add clippy rustfmt \
 && apt-get update \
 && apt-get install -y --no-install-recommends lld \
 && rm -rf /var/lib/apt/lists/*
# Link with lld instead of the default bfd: bfd needs several GiB to link the
# arrow/iceberg/aws-lc test binaries and gets OOM-killed in a small Docker VM.
# Target-specific so only the container's (linux) builds are affected.
ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=lld" \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=lld"
