# 全部服务与应用共用的镜像构建文件（设计文档 §9、安全编码规范 SEC-100）。
#
# 用法：通过 scripts/docker-build.sh（make docker / make docker SVC=<名称>）构建。脚本只把目标模块
# 及其 go.mod 中 replace 指向的本地模块（递归）打包为构建上下文，因此本文件中的 COPY . 只包含所需模块。
# 也可以直接以仓库根目录为上下文构建（上下文较大，结果相同）：
#   docker build -f deploy/docker/Dockerfile --build-arg SVC=apps/iotctl .
#
# - SVC：目标模块目录（services/<svc>、apps/<app> 或 test），入口默认为 <SVC>/cmd/<目录名>；
# - MAIN：可选，入口 main 包相对模块目录的路径（如 test 模块中示例服务的 ./cmd/obsdemo），默认 ./cmd/<SVC 目录名>；
# - 构建阶段不预先 go mod download：go build 只下载入口实际用到的模块（test 模块带有大量测试依赖）；
# - 构建阶段在 GOWORK=off 下编译（模块独立构建，依赖 replace 指向的本地模块），CGO_ENABLED=0 静态链接，
#   以 $BUILDPLATFORM 交叉编译到 $TARGETPLATFORM，支持多架构；
# - 运行阶段为 distroless static nonroot：只含一个静态二进制，以 65532 用户运行，不写任何文件，
#   可在只读根文件系统、丢弃全部 capabilities 下运行。
# 基础镜像按 tag + digest 固定（DEP-40），由 Dependabot 每周检查升级。

ARG GO_IMAGE=golang:1.27.3-alpine3.24@sha256:fa3d596898d9f126af7c01d14ee7597bab3f39cccf392ef36b69fe77cd681f18
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian13:nonroot@sha256:25ac8f0c3b2334a9eb05452266bd4697864a8c8ef0ef71e5e6480d7f92868329

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG SVC
ARG MAIN
ARG VERSION=dev
ARG COMMIT=none
ARG BUILD_TIME=unknown
ARG GOPROXY=https://proxy.golang.org,direct
ARG TARGETOS
ARG TARGETARCH
ENV CGO_ENABLED=0 \
    GOWORK=off \
    GOFLAGS=-mod=readonly \
    GOTOOLCHAIN=local \
    GOPROXY=${GOPROXY}
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    test -n "${SVC}" || { echo "缺少 --build-arg SVC=<services/xxx|apps/xxx>" >&2; exit 1; }; \
    main="${MAIN:-./cmd/$(basename "${SVC}")}"; \
    test -f "${SVC}/go.mod" -a -d "${SVC}/${main}" || { echo "${SVC} 不是带入口 ${main} 的模块" >&2; exit 1; }; \
    cd "${SVC}"; \
    GOOS="${TARGETOS}" GOARCH="${TARGETARCH}" go build -trimpath -buildvcs=false \
      -ldflags "-s -w \
        -X github.com/dengxinlin/iot-platform/pkg/buildinfo.Version=${VERSION} \
        -X github.com/dengxinlin/iot-platform/pkg/buildinfo.Commit=${COMMIT} \
        -X github.com/dengxinlin/iot-platform/pkg/buildinfo.BuildTime=${BUILD_TIME}" \
      -o /out/app "${main}"

FROM ${RUNTIME_IMAGE}
ARG SVC
# NAME 为镜像名（目标目录名，如 iotctl），由构建脚本传入，只用于标签
ARG NAME
ARG VERSION=dev
ARG COMMIT=none
ARG BUILD_TIME=unknown
# OCI 标准注解（https://github.com/opencontainers/image-spec/blob/main/annotations.md）
LABEL org.opencontainers.image.title="${NAME}" \
      org.opencontainers.image.description="IoT 平台 ${SVC}" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${BUILD_TIME}" \
      org.opencontainers.image.source="https://github.com/dengxinlin/iot-platform" \
      org.opencontainers.image.url="https://github.com/dengxinlin/iot-platform" \
      org.opencontainers.image.vendor="dengxinlin" \
      org.opencontainers.image.base.name="gcr.io/distroless/static-debian13:nonroot"
COPY --from=build /out/app /usr/local/bin/app
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/app"]
