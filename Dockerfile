# Multi-stage production image for NetPulse
FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/netpulse-server ./cmd/server

FROM alpine:3.21
RUN apk add --no-cache ca-certificates && adduser -D -H -u 10001 netpulse
WORKDIR /app
COPY --from=builder /out/netpulse-server /app/netpulse-server
RUN mkdir -p /app/data && chown -R netpulse:netpulse /app/data
USER netpulse
EXPOSE 8080 9090
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1
ENTRYPOINT ["/app/netpulse-server"]
