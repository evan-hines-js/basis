# Cross-compile image for basis-{controller,agent}.
#
# We build this image once with `docker build`, then `docker run` it from
# bootstrap.sh. Without it, every bootstrap run re-executes `apt-get install`
# inside a fresh `--rm` container, which dominates wall time.
#
# RUST is the exact release rust-toolchain.toml pins (bootstrap.sh passes it).
# `rust:1` and `rust:1-bookworm` are moving tags — when they shift to a new
# rustc, every cached cargo fingerprint becomes stale.
#
# Debian 12 on purpose: the binaries run on the hosts themselves and need a C
# library at least as new as this image's, so a newer Debian here would leave
# older hosts behind.
ARG RUST
FROM rust:${RUST}-bookworm

RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
        cmake \
        clang \
        protobuf-compiler \
        pkg-config \
 && rm -rf /var/lib/apt/lists/*
