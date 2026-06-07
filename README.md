# falcon-net

> A gateway for games with multi communication channel

falcon-net 是一个面向游戏的网关，支持多种通信通道：**TCP**、**KCP**（基于 UDP 的可靠传输）和 **Raw UDP**（不做可靠性处理，由上层应用处理丢包）。

## 环境要求

- Go 1.15+（`go.mod` 中声明为 `go 1.15`）
- 依赖通过 Go Modules 管理（`go.mod` / `go.sum`），构建时自动下载并校验

## 构建

```bash
# 进入项目根目录
cd falcon-net

# 编译到当前目录，生成可执行文件 falcon-net
go build -o falcon-net .
```

常用变体：

```bash
# 仅下载依赖（可提前缓存，不编译）
go mod download

# 交叉编译 Linux 部署版本（Docker / 服务器常用）
GOOS=linux GOARCH=amd64 go build -o falcon-net-linux .

# 静态编译（无 CGO，便于放进精简镜像）
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o falcon-net .
```

依赖相关：

```bash
go mod tidy      # 整理 go.mod / go.sum（增删依赖）
go mod verify    # 校验已下载依赖与 go.sum 一致
```

## 启动

### 方式一：先编译再运行（推荐）

```bash
go build -o falcon-net .
./falcon-net
```

### 方式二：免编译直接运行

```bash
go run .
```

### 默认监听端口

不带任何参数启动时，使用以下默认值：

| 服务    | 默认地址            | 对应参数            | 说明                                   |
| ------- | ------------------- | ------------------- | -------------------------------------- |
| TCP     | `:6789`             | `--listen`          | TCP 监听地址                           |
| KCP     | `:6789`             | `--listen`          | 与 TCP 复用同一地址（UDP，端口不冲突） |
| Raw UDP | `:6790`             | `--raw-udp-listen`  | 原始 UDP 监听地址                      |
| pprof   | `0.0.0.0:6060`      | （硬编码）          | 性能分析端口，固定开启                 |

### 带参数启动示例

```bash
# 自定义监听端口
./falcon-net --listen :7000 --raw-udp-listen :7001

# 开启 FEC 前向纠错
./falcon-net --fec --datashard 10 --parityshard 3

# 查看全部参数
./falcon-net --help
```

## 命令行参数

| 参数               | 默认值  | 说明                                                        |
| ------------------ | ------- | ----------------------------------------------------------- |
| `--listen`         | `:6789` | TCP / KCP 监听地址                                           |
| `--raw-udp-listen` | `:6790` | Raw UDP 监听地址                                             |
| `--read-deadline`  | `15s`   | 单连接读超时                                                |
| `--txqueuelen`     | `128`   | 单连接发送队列长度，超出则丢包                              |
| `--sockbuf`        | `0`     | 单连接 TCP socket 缓冲区，0 表示由操作系统调整              |
| `--kcp-sockbuf`    | `4194304` | UDP listener socket 缓冲区                                 |
| `--sndwnd`         | `32`    | 单连接 KCP 发送窗口（包数）                                  |
| `--recwnd`         | `32`    | 单连接 KCP 接收窗口（包数）                                  |
| `--kcp-mtu`        | `1280`  | UDP 包 MTU（不含 IP 20 + UDP 8）                             |
| `--dscp`           | `46`    | 设置 DSCP（6bit）                                            |
| `--nodelay`        | `1`     | KCP nodelay，0 关闭 / 1 开启                                 |
| `--interval`       | `20`    | KCP 工作频率 / 刷新间隔（ms）                                |
| `--resend`         | `1`     | KCP 快速重传，0 关闭 / 1 跨一个 ACK 即重传                   |
| `--nc`             | `1`     | KCP 非退让流控（关闭拥塞控制）                               |
| `--rpm-limit`      | `200`   | 单连接每分钟请求数限制                                       |
| `--ack-nodelay`    | `true`  | 收到包后立即 flush ACK                                       |
| `--fec`            | `false` | 是否开启 FEC 前向纠错                                        |
| `--datashard`      | `10`    | Reed-Solomon 纠删码 - data shard                             |
| `--parityshard`    | `3`     | Reed-Solomon 纠删码 - parity shard                           |
| `-c`               | `""`    | 从 JSON 配置文件加载（非空时会覆盖命令行参数）              |

## 协议格式

读取的每个数据包格式（流式通道 TCP / KCP）：

```
| 2B size | 1B msgID | DATA |
```

## 目录结构

```
falcon-net/
├── main.go            # 入口：启动 TCP / KCP / Raw UDP 三类服务
├── handler/           # 会话与消息处理
├── model/             # 房间管理等业务模型
├── msg/               # 消息编解码
├── proto/             # protobuf 生成代码
├── raw-udp/           # Raw UDP 实现
├── sess/              # 会话配置与请求定义
├── utils/             # 工具函数
├── helm/              # Helm 部署 chart
├── .docker/           # Docker 相关
├── protocol.proto     # 协议定义
└── gen_proto.sh       # protobuf 生成脚本
```
