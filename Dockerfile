# syntax=docker/dockerfile:1.7
# cdcell runtime image: build in celld's Rust toolchain, run on Debian slim
# as a non-root user. `docker build -t cdcell .` (BuildKit).
#
# CARGO_BUILD_JOBS defaults to 2 so the build fits a small Docker VM
# (a 4 GiB Docker Desktop VM on an 8 GB Mac); raise it on a bigger machine:
#   docker build --build-arg CARGO_BUILD_JOBS=8 -t cdcell .

ARG RUST_VERSION=1.98.1

FROM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
ARG CARGO_BUILD_JOBS=2
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS} CARGO_TERM_COLOR=never CARGO_INCREMENTAL=0
# Link with lld (as scripts/rust-dev.Dockerfile does): bfd needs several GiB
# to link arrow/iceberg/aws-lc and gets OOM-killed in a small Docker VM.
RUN apt-get update && \
    apt-get install -y --no-install-recommends lld && \
    rm -rf /var/lib/apt/lists/*
ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=lld" \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=lld"
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,id=cdcell-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cdcell-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cdcell-release-target-${TARGETARCH},target=/src/target,sharing=locked \
    mkdir -p /out && \
    cargo build --release --locked -p cdcell && \
    install -m 755 target/release/cdcell /out/cdcell

FROM debian:bookworm-20261104-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --system --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin cdcell
COPY LICENSE /usr/share/doc/cdcell/
COPY --from=build /out/cdcell /usr/local/bin/cdcell
USER 10001:10001
ENTRYPOINT ["cdcell"]
