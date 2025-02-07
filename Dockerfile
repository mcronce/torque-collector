FROM mcronce/rust-pgo:1.84 AS builder

ARG \
	RUSTC_WRAPPER \
	CARGO_INCREMENTAL=1 \
	SCCACHE_ENDPOINT \
	SCCACHE_S3_USE_SSL=off \
	SCCACHE_BUCKET \
	AWS_ACCESS_KEY_ID \
	AWS_SECRET_ACCESS_KEY

WORKDIR /repo
COPY Cargo.toml Cargo.lock /repo/

RUN \
	mkdir -v /repo/src && \
	echo 'fn main() {}' > /repo/src/main.rs && \
	cargo update && \
	cargo build --release && \
	bash -exc "if [ '${RUSTC_WRAPPER}' == '/usr/bin/sccache' ]; then /usr/bin/sccache -s; fi" && \
	rm -Rvf /repo/src

COPY src /repo/src

RUN \
	touch src/main.rs && \
	cargo build --release && \
	bash -exc "if [ '${RUSTC_WRAPPER}' == '/usr/bin/sccache' ]; then /usr/bin/sccache -s; fi"

RUN strip target/release/torque-collector

FROM gcr.io/distroless/cc-debian12
COPY --from=builder /repo/target/release/torque-collector /usr/local/bin/
EXPOSE 80
ENV \
	LISTEN=0.0.0.0:80 \
	RUST_LOG=info,sqlx=warn,actix-web=debug
ENTRYPOINT ["/usr/local/bin/torque-collector"]

