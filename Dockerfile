FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY gen gen
COPY internal internal
COPY migrations migrations
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

# One image per service, holding one binary and no shell, run as a non-root user.
FROM gcr.io/distroless/static-debian13:nonroot AS base
# Metrics and health checks, reachable from other containers.
ENV OPS_ADDR=:9090

FROM base AS api
COPY --from=build /out/api /app
ENTRYPOINT ["/app"]

FROM base AS worker
COPY --from=build /out/worker /app
ENTRYPOINT ["/app"]

FROM base AS publisher
COPY --from=build /out/publisher /app
ENTRYPOINT ["/app"]

FROM base AS scheduler
COPY --from=build /out/scheduler /app
ENTRYPOINT ["/app"]

FROM base AS migrate
COPY --from=build /out/migrate /app
ENTRYPOINT ["/app"]

FROM base AS testserver
COPY --from=build /out/testserver /app
ENTRYPOINT ["/app"]

FROM base AS check
COPY --from=build /out/check /app
ENTRYPOINT ["/app"]

FROM base AS keys
COPY --from=build /out/keys /app
ENTRYPOINT ["/app"]

FROM base AS web
COPY --from=build /out/web /app
ENTRYPOINT ["/app"]

# Runs as root to give each certificate to the user that needs it, then exits.
FROM gcr.io/distroless/static-debian13 AS certs
COPY --from=build /out/certs /app
ENTRYPOINT ["/app"]
