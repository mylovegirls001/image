# ============================================================
# Scratch 版：一个静态 Go 管理器替代 start.sh，零 shell / 零 coreutils
# 架构: amd64 / arm64（TARGETARCH 选择 files/ 下对应二进制）
# 预估体积: ~2-3 MB（scratch + UPX 压缩的静态二进制 + CA 证书）
#
# 设计要点：
#   1. 二进制预编译好放在 files/（E2B 交叉编译 + UPX -9 压缩），
#      构建时按 TARGETARCH 选对应架构 COPY——构建机无需 Go 环境，
#      也不用拉 222MB 的 golang 构建镜像，构建秒级完成。
#   2. 管理器用 Go 实现 start.sh 全部逻辑：A2B_* 解析、下载 a2b、ELF 校验、
#      前台/后台模式、PID 保活、僵尸回收、信号转发。scratch 无需任何外部命令。
#   3. PID 1 职责：周期性 Wait4 回收孤儿孙进程（c 被启动器 setsid 后过继给本进程），
#      并转发 SIGTERM/SIGINT 给子进程，保证 docker stop 优雅退出。
#   4. a2b 启动器不在构建时内置：由管理器运行时下载，改启动器无需重建镜像。
#   5. CA 证书用于 HTTPS 下载 a2b / a2bc。
#
# 构建: cd scratch && docker build -t a2bc .
#       （普通 docker build=amd64；arm64 用 buildx --platform linux/arm64）
# 运行: docker run -d --network host \
#         -e A2B_SERVER='你的连接串' -e A2B_CODE=a2b_01 \
#         a2bc
# ============================================================

ARG TARGETARCH=amd64

# ---- 阶段 1：准备 CA 证书 + 可执行二进制 ----
FROM alpine:3.21 AS stage
# ARG 必须在 FROM 之后声明才能在本阶段指令中使用
ARG TARGETARCH=amd64
RUN apk add --no-cache ca-certificates
# 按构建平台选对应架构的预编译二进制（files/ 下已放好两个架构）
COPY files/a2b-supervisor-${TARGETARCH} /a2b-supervisor
# 用 shell 设置可执行位（scratch 无 shell，且避免依赖 BuildKit 的 COPY --chmod）
RUN chmod +x /a2b-supervisor

# ---- 阶段 2：最小运行镜像 ----
FROM scratch
COPY --from=stage /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=stage /a2b-supervisor /a2b-supervisor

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
