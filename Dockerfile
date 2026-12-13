FROM ubuntu:noble AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates \
    pkg-config libssl-dev protobuf-compiler \
    build-essential cmake golang-go perl \
    libavcodec-dev libavdevice-dev libavfilter-dev libavformat-dev \
    libavutil-dev libswresample-dev libswscale-dev \
    git ninja-build clang python3 \
    && rm -rf /var/lib/apt/lists/*
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
ENV PATH=/root/.cargo/bin:$PATH
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY ingest-core/Cargo.toml ingest-core/
COPY ingest-cli/Cargo.toml ingest-cli/
COPY ingest-server/Cargo.toml ingest-server/
RUN mkdir -p ingest-core/src ingest-cli/src ingest-server/src && \
    echo "fn main() {}" > ingest-server/src/main.rs && \
    echo "fn main() {}" > ingest-cli/src/main.rs && \
    touch ingest-core/src/lib.rs && \
    cargo build --release -p ingest-server 2>/dev/null || true
COPY . .
RUN cargo build --release -p ingest-server

FROM ubuntu:noble
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/ingest-server /usr/local/bin/
COPY .ingest/config.toml /etc/ingest/config.toml
EXPOSE 50051
CMD ["ingest-server"]
