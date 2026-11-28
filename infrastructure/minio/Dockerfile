# MinIO server + mc client built from the official AGPL-3.0 source.
# MinIO stopped publishing community container images (minio/minio and quay.io/minio/* are
# no longer pullable), and github.com/minio/minio is archived; the last community release
# tags are pinned here.
ARG MINIO_GO_IMAGE=golang:1.24-bookworm
FROM ${MINIO_GO_IMAGE} AS build
ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
ARG MC_RELEASE=RELEASE.2025-08-13T08-35-41Z
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
WORKDIR /src
RUN git clone --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio.git minio \
 && cd minio && go build -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/minio . \
 && cd /src && git clone --depth 1 --branch "${MC_RELEASE}" https://github.com/minio/mc.git mc \
 && cd mc && go build -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/mc .

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home --uid 1000 minio && mkdir -p /data && chown minio /data
COPY --from=build /out/minio /out/mc /usr/local/bin/
USER minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
