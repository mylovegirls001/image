# ============================================================
# Scratch 版（源码构建）：多阶段从 main.go 编译 supervisor，零 shell / 零 coreutils
# 架构: amd64 / arm64（由 buildx 的 TARGETARCH 决定 Go 的 GOARCH）
# 预估体积: ~10 MB（scratch + 未压缩静态 supervisor ~5.5MB + CA 证书）
#   scratch/ 预编译版用 UPX -9 压到 ~1.8MB（镜像 ~2-3MB）；本目录从源码构建
#   未加 UPX，体积略大但换来"改 main.go 即生效"。如需压缩可在 builder 末尾加 upx。
#
# 与 scratch/ 的区别：
#   - scratch/     : supervisor 预编译好放在 files/，构建时 COPY，
#                    构建机无需 Go，但改 main.go 要先重新交叉编译并更新 files/。
#   - scratch-code/: 本目录，Dockerfile 用 golang 构建阶段直接从 main.go 源码编译，
#                    改 main.go 后 docker build 即生效，无需维护预编译二进制。
#
# 设计要点：
#   1. supervisor 用 CGO_ENABLED=0 静态编译，scratch 里无需动态链接器。
#   2. supervisor 实现 start.sh 全部逻辑：A2B_* 解析、下载 a2b、ELF 校验、
#      前台/后台模式、PID 保活、僵尸回收、信号转发。scratch 无需任何外部命令。
#   3. PID 1 职责：周期性 Wait4 回收孤儿孙进程（c 被启动器 setsid 后过继给本进程），
#      并转发 SIGTERM/SIGINT 给子进程，保证 docker stop 优雅退出。
#   4. a2b 启动器不在构建时内置：由 supervisor 运行时下载，改启动器无需重建镜像。
#   5. CA 证书用于 HTTPS 下载 a2b / a2bc。
#
# 构建: cd scratch-code && docker build -t a2bc .
#       （普通 docker build=amd64；arm64 用 buildx --platform linux/arm64，
#        会安全地把 TARGETARCH 传给 Go 交叉编译）
# 运行: docker run -d --network host \
#         -e A2B_SERVER='你的连接串' -e A2B_CODE=a2b_01 \
#         a2bc
# ============================================================

# ---- 阶段 1：从源码静态编译 supervisor ----
FROM golang:1.24-alpine AS builder
WORKDIR /src
# buildx 会注入 TARGETOS/TARGETARCH；普通 docker build 用下面的默认值。
# builder 里显式设 GOOS/GOARCH，所以 builder 本身跑在哪个平台都不影响产物架构。
ARG TARGETOS=linux
ARG TARGETARCH=amd64
COPY go.mod ./
COPY main.go ./
# CGO_ENABLED=0 保证纯静态，scratch 无 libc 也能跑；
# -s -w 去掉符号表和调试信息，缩小二进制。
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /a2b-supervisor .

# ---- 阶段 2：准备 CA 证书（HTTPS 下载 a2b 需要） ----
FROM alpine:3.21 AS certs
RUN apk add --no-cache ca-certificates

# ---- 阶段 3：最小运行镜像 ----
FROM scratch
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /a2b-supervisor /a2b-supervisor

# a2b 运行参数（13 个，统一 A2B_ 前缀大写）
# -e KEY=VALUE 注入；空值 = 不传。A2B_CODE 未传/非法时随机 a2b_1~30。
ENV A2B_F="" \
    A2B_S="" \
    A2B_SERVER="" \
    A2B_C="" \
    A2B_CONFIG="" \
    A2B_UP="" \
    A2B_DOWN="" \
    A2B_DIAL_MODE="" \
    A2B_CC="" \
    A2B_LOG="" \
    A2B_TCP_LINKS="" \
    A2B_CODE="" \
    A2B_CHROME_PARROT=""

ENTRYPOINT ["/a2b-supervisor"]
