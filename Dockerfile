FROM rust:alpine AS builder
RUN apk add --no-cache musl-dev pkgconfig
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY static ./static
RUN cargo build --release --locked

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata ffmpeg
WORKDIR /app
COPY --from=builder /app/target/release/dispatcharr-rs /usr/local/bin/dispatcharr-rs
EXPOSE 9191
ENV DISPATCHARR_PORT=9191
ENV DISPATCHARR_DATA_DIR=/data
ENTRYPOINT ["/usr/local/bin/dispatcharr-rs"]
