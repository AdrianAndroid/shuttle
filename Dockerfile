# shuttle 双 target 镜像：
#   --target prod  → 静态二进制 + alpine，用于部署（默认）
#   --target dev   → 官方 golang 镜像，源码挂载后用 `go run` 跑，便于改代码
#
# 构建不依赖任何代理：GOPROXY 走 goproxy.cn，基础镜像走本机 docker 镜像源。

ARG GO_VERSION=1.27

FROM golang:${GO_VERSION}-alpine AS base
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY} CGO_ENABLED=0 GOFLAGS=-trimpath
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

FROM base AS build
ARG VERSION=dev
ARG COMMIT=none
COPY . .
RUN go build -ldflags "-s -w -X github.com/adrianandroid/lattice/shuttle/internal/version.Version=${VERSION} -X github.com/adrianandroid/lattice/shuttle/internal/version.Commit=${COMMIT}" -o /out/shuttle ./cmd/shuttle \
 && go build -ldflags "-s -w" -o /out/sendspan ./cmd/sendspan

# dev：直接跑源码，配合 compose 的 volumes 挂载
FROM base AS dev
RUN apk add --no-cache curl tzdata
ENV LATTICE_LISTEN=:8099 LATTICE_UI_LISTEN=:8098
EXPOSE 8099 8098
CMD ["go", "run", "./cmd/shuttle"]

FROM alpine:3.20 AS prod
RUN apk add --no-cache ca-certificates tzdata \
 && adduser -D -u 10001 shuttle
ENV TZ=Asia/Shanghai \
    LATTICE_LISTEN=:8099 \
    LATTICE_UI_LISTEN=:8098
COPY --from=build /out/shuttle /usr/local/bin/shuttle
COPY --from=build /out/sendspan /usr/local/bin/sendspan
USER 10001
EXPOSE 8099 8098
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD ["/usr/local/bin/shuttle", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/shuttle"]
