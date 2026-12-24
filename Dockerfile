FROM golang:alpine AS build
ARG VERSION=dev
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags "-X main.version=${VERSION}" -o wavelog_worker .

FROM scratch
# CA bundle is needed for rediss:// (Redis over TLS)
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
WORKDIR /app
COPY --from=build /app/wavelog_worker .
USER 1000:1000
EXPOSE 9000 9001
CMD ["./wavelog_worker", "--config", "config.yaml"]
