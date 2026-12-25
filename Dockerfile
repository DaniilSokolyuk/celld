# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.98.1
ARG CELLD_COMMIT=unknown

FROM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
# `release` for shipped artifacts; a fast-loop caller passes `lab` to skip
# the fat-LTO relink and keep incremental state in the target cache.
ARG CELLD_PROFILE=release
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
# The flags of the guarded SQLite: docs/building.md.
COPY .cargo ./.cargo
COPY crates ./crates
RUN --mount=type=cache,id=celld-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=celld-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=celld-target-${TARGETARCH},target=/src/target,sharing=locked \
    mkdir -p /out && \
    cargo build --profile "${CELLD_PROFILE}" --locked -p celld && \
    install -m 755 "target/${CELLD_PROFILE}/celld" /out/celld

# The final image depends on this stage, so a break in the engine's tests or
# lints stops the build.
FROM build AS test
ARG TARGETARCH
RUN rustup component add clippy
# The ltx fault-injection oracle diffs databases with the sqlite3 CLI.
RUN apt-get update && \
    apt-get install -y --no-install-recommends sqlite3 curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*
# The deploy tests bundle fixtures through esbuild, as a Worker deploy does.
# Pinned by version and by the npm tarballs' sha512. Test stage only: the
# shipped image has no esbuild.
ARG ESBUILD_VERSION=0.25.10
ARG ESBUILD_SHA512_AMD64=4125fcd4a845a191b07a75723e86deae081d5b59eb4194af7d50c02145ebdd6a8b459199a9693f3f84fca7648ff9d7b64abe473dcbe385c273122ba52a09f1b4
ARG ESBUILD_SHA512_ARM64=e65b8958de98281b1ac1de5ff62e3e73e81e622544c36d05556e71d2fd6410c58dabc51cb458c388c0130712ef9a61c0e1b7fb17a85345a260b60845afd8b389
RUN case "${TARGETARCH}" in \
      amd64) ESBUILD_PACKAGE=linux-x64 ESBUILD_SHA512="${ESBUILD_SHA512_AMD64}" ;; \
      arm64) ESBUILD_PACKAGE=linux-arm64 ESBUILD_SHA512="${ESBUILD_SHA512_ARM64}" ;; \
      *) echo "unsupported architecture ${TARGETARCH} for esbuild" >&2; exit 1 ;; \
    esac && \
    curl -fsSL -o /tmp/esbuild.tgz "https://registry.npmjs.org/@esbuild/${ESBUILD_PACKAGE}/-/${ESBUILD_PACKAGE}-${ESBUILD_VERSION}.tgz" && \
    echo "${ESBUILD_SHA512}  /tmp/esbuild.tgz" | sha512sum -c - && \
    tar -xzf /tmp/esbuild.tgz -C /tmp package/bin/esbuild && \
    install -m 755 /tmp/package/bin/esbuild /usr/local/bin/esbuild && \
    rm -rf /tmp/esbuild.tgz /tmp/package
# A test compares the settings that celld knows with the documents.
COPY docs ./docs
RUN --mount=type=cache,id=celld-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=celld-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=celld-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo test --profile "${CELLD_PROFILE}" --locked && \
    cargo clippy --profile "${CELLD_PROFILE}" --all-targets --locked -- -D warnings

FROM debian:bookworm-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*
ARG CELLD_COMMIT
ARG CELLD_VERSION=unknown
LABEL org.opencontainers.image.title="celld" \
      org.opencontainers.image.revision="${CELLD_COMMIT}" \
      org.opencontainers.image.version="${CELLD_VERSION}"
COPY LICENSE NOTICE /usr/share/doc/celld/
COPY --from=test /out/celld /usr/local/bin/celld
ENTRYPOINT ["/usr/local/bin/celld"]
