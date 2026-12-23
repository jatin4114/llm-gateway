# One image, two binaries: /gateway (default) and /usage-worker.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN for svc in gateway usage-worker; do \
      CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
        -ldflags="-s -w -X main.version=${VERSION}" -o /out/$svc ./cmd/$svc || exit 1; \
    done

FROM gcr.io/distroless/static-debian12:nonroot
ARG VERSION=dev
LABEL org.opencontainers.image.source="https://github.com/jatin4114/llm-gateway" \
      org.opencontainers.image.description="OpenAI-compatible LLM gateway" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="MIT"
COPY --from=build /out/gateway /out/usage-worker /
COPY config.dev.yaml /config.dev.yaml
# Numeric UID (distroless "nonroot") so Kubernetes runAsNonRoot can verify it.
USER 65532:65532
EXPOSE 8080 9091
ENTRYPOINT ["/gateway"]
CMD ["-config", "/config.dev.yaml"]
