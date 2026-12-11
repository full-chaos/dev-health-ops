# Corpus-only provider stub (ci/auth_corpus_external.sh). Not a release image: no workflow builds or pushes it, and
# docker/go-worker.Dockerfile never copies this binary (internal/cigates/workflows checks both).
ARG GO_BUILD_IMAGE="ghcr.io/full-chaos/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d"
ARG GO_RUNTIME_IMAGE="gcr.io/distroless/static-debian12:nonroot@sha256:f5b485ea962d9bd1186b2f6b3a061191539b905b82ec395de78cbfae51f20e35"

FROM --platform=$BUILDPLATFORM ${GO_BUILD_IMAGE} AS build
ARG TARGETOS
ARG TARGETARCH
ENV CGO_ENABLED=0 GOFLAGS="-mod=readonly"
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party/vendor/atlassian ./third_party/vendor/atlassian
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd ./cmd
COPY contracts ./contracts
COPY internal ./internal
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    GOOS="${TARGETOS}" GOARCH="${TARGETARCH}" go build -buildvcs=false -trimpath -ldflags="-s -w -buildid=" \
      -o /out/providerstub ./internal/testsupport/providerstub/cmd/providerstub

FROM ${GO_RUNTIME_IMAGE} AS providerstub
COPY --from=build /out/providerstub /usr/local/bin/providerstub
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/providerstub"]
