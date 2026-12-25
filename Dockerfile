# The deployment artifact: the Notes binary, built for the machine it runs on.
#
# `ratatoskr-workspace/docs/DEPLOYMENT_TARGET.md` fixes the target as one Raspberry Pi 5: `aarch64`,
# Debian 12, glibc 2.36. A binary linked against a newer glibc does not start against an older one,
# so the builder is Debian 12 (`bookworm`) as well, and the runtime stage is the same release.
#
# Three stages, in this order: `builder`, `export` and `runtime`. A plain `docker build` builds the
# LAST stage, so `runtime` stays last; CI's arm64 smoke test runs the binary in it. `export` holds only
# the binary that `deploy/systemd/ratatoskr-notes.service` starts, and is what `ratatoskr-workspace`'s
# reusable-release-artifact workflow publishes for each commit on main:
#
#     docker buildx build --platform linux/arm64 --target export --output type=local,dest=out .
#
# Both base images are pinned by digest as well as by tag, so a re-pushed tag cannot change the
# artifact without a commit here.

# ---------------------------------------------------------------------------------------------
# builder
# ---------------------------------------------------------------------------------------------
# The same toolchain as `rust-toolchain.toml`, so cargo does not download a second one.
FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS builder

# `git` because the contracts crates are git dependencies pinned to a SHA; a C compiler is already in
# the image for `ring`.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git pkg-config \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# The commit this artifact was built from. The binary does not read it yet; the argument keeps the
# build command the same as in the other repositories.
ARG RATATOSKR_GIT_SHA=unknown
ENV RATATOSKR_GIT_SHA=${RATATOSKR_GIT_SHA}

COPY . .

# `--locked`, as the gate builds. Only the deployed binary: the release-artifact check refuses a binary
# that no unit starts, and a unit whose binary is missing.
#
# The registry, the git checkouts and `target/` are BuildKit cache mounts, so a rebuild compiles only
# what changed. A cache mount is not part of the layer, so the binary is copied to `/out` in the same
# step.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked \
      -p ratatoskr-notes --bin ratatoskr-notes \
 && mkdir /out \
 && cp target/release/ratatoskr-notes /out/

# ---------------------------------------------------------------------------------------------
# export
# ---------------------------------------------------------------------------------------------
# Only the binary: the local exporter writes this stage's whole filesystem, and all of it is published.
FROM scratch AS export
COPY --from=builder /out/ /

# ---------------------------------------------------------------------------------------------
# runtime
# ---------------------------------------------------------------------------------------------
FROM debian:12-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime

# The trust store that a TLS connection to the database or the bus verifies against.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --no-create-home --shell /usr/sbin/nologin ratatoskr

COPY --from=builder /out/ratatoskr-notes /usr/local/bin/

USER ratatoskr
ENTRYPOINT ["/usr/local/bin/ratatoskr-notes"]
