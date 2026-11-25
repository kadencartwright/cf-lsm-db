# slate-lake-compute: built for linux/amd64 (Cloudflare Containers run amd64).
FROM rust:1.95.0-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml build.rs ./
COPY proto proto
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/slate-lake-compute /slate-lake-compute

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /slate-lake-compute /usr/local/bin/slate-lake-compute
ENV PORT=50051
EXPOSE 50051
USER 65534
ENTRYPOINT ["/usr/local/bin/slate-lake-compute"]
