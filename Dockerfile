FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/tailsieve ./cmd/proxy && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/loadgen ./cmd/loadgen

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/tailsieve /usr/local/bin/tailsieve
COPY --from=builder /out/loadgen /usr/local/bin/loadgen
EXPOSE 4317 4318 9090
ENTRYPOINT ["/usr/local/bin/tailsieve"]
CMD ["-config", "/etc/tailsieve/config.yaml"]
