# udp2http

在若干条 HTTP 通道上传输 UDP 数据报，构成一条点对点的**不可靠数据报管道**。

## 思路

```
TUN ⇄ tun2udp ⇄ (本地 UDP) ⇄ udp2http ⇄ (若干 HTTP 通道) ⇄ udp2http ⇄ (本地 UDP) ⇄ tun2udp ⇄ TUN
```

- **管道只传数据报，不保证可靠**：队列满了就丢，通道断了，里面的数据报也丢。可靠性交给上层协议，比如 TUN 里应用自己的 TCP，或者 WireGuard、KCP、QUIC 等。中间层只负责尽力传送，这就是端到端原则。
- **所有通道共享一个发送队列，按拉取方式工作**：每条通道发完一个数据报，才取下一个。快的通道自然传得多；一条通道卡住时，只扣住手上那一点数据，其他通道照常工作。不需要会话、序号、重传，也不需要检测通道是否卡住。
- **通道就是普通的 HTTP（WebSocket）**：可以直连，也可以经过自己的 CDN 或反向代理；可以同时连接多个入口。认证在通道建立时用 `Authorization` 头做一次，是可选的。数据报本身不再校验，安全由通道的 TLS 保证。
- **本地接口是 UDP 端口**：任何基于 UDP 的东西都能直接跑在上面。需要三层网络时，用 `tun2udp` 把 TUN 接到这个端口上。

## 组成

- `udp2http.py`：本地 UDP 端口和 HTTP 通道之间的桥。既能作为客户端主动建立通道（`-c`），也能作为服务端接受通道（`-l`），两种角色可以同时使用。依赖 aiohttp。
- `tun2udp.py`：TUN 设备和 UDP 之间的桥，一个 IP 包对应一个数据报，只依赖标准库，只支持 Linux。

## 安装

```sh
pip install aiohttp
# 或
uv sync
```

## 用法

### 1. 组网：两端各跑一套 TUN + tun2udp + udp2http

服务端（有公网地址，或者放在 CDN 或反向代理后面）：

```sh
ip tuntap add dev tun0 mode tun user $USER   # 指定 user 后, tun2udp 无需 root
ip link set tun0 up mtu 1400
ip addr add 10.0.1.2/30 dev tun0

python3 tun2udp.py -i tun0 -l 127.0.0.1:5000 -p 127.0.0.1:5001
python3 udp2http.py -u 127.0.0.1:5001 -p 127.0.0.1:5000 -l 127.0.0.1:8080 --path /tunnel -t TOKEN
```

客户端：

```sh
ip tuntap add dev tun0 mode tun user $USER
ip link set tun0 up mtu 1400
ip addr add 10.0.1.1/30 dev tun0

python3 tun2udp.py -i tun0 -l 127.0.0.1:5000 -p 127.0.0.1:5001
python3 udp2http.py -u 127.0.0.1:5001 -p 127.0.0.1:5000 \
    -c wss://a.example.com/tunnel -c wss://b.example.com/tunnel -n 2 -t TOKEN
```

这样两端就通过 `10.0.1.1` 和 `10.0.1.2` 互通了。`-c` 可以重复，用来连接多个入口；`-n` 指定每个入口开几条通道。

服务端的 `-l` 一般放在 nginx 或 CDN 后面，由它们终结 TLS 并转发 WebSocket。需要直连 TLS 时，可以加 `--cert` 和 `--key`。

### 2. 在上面跑代理

把需要代理的流量直接发往对端的 TUN 地址即可。比如用 [clj-nproxy](https://github.com/vhqr0/clj-nproxy)：服务端在 `10.0.1.2` 上监听 trojan，客户端按域名分流，把需要代理的流量交给这个出站：

```clojure
{:type :proxy
 :net-opts {:type :tcp :host "10.0.1.2" :port 1080}
 :proxy-opts {:type :trojan :password "..."}}
```

trojan 不需要等待服务端的应答，比 socks5 每条连接少两个 RTT。TUN 上只需要对端这个小网段的路由，不用改默认路由，也不用改 DNS。

### 3. 直接承载其他 UDP 协议

不用 `tun2udp`，也可以把其他 UDP 程序直接对接到 udp2http 的本地端口上。比如 WireGuard：客户端把 peer 的 endpoint 设为 `127.0.0.1:5001`；服务端 udp2http 的 `-p` 设为 WireGuard 的监听端口。

## 参数

`udp2http.py`：

| 参数 | 说明 |
|---|---|
| `-u, --udp` | 本地 UDP 地址，默认 `127.0.0.1:5001` |
| `-p, --peer` | 固定的本地对端，只接收和发送给它。不指定时，发给最后一个发来数据的地址 |
| `-c, --connect` | 主动连接的 ws/wss URL，可重复 |
| `-n, --channels` | 每个 `-c` URL 的通道数，默认 1 |
| `-l, --listen` | 接受通道的 HTTP 地址 |
| `--path` | 通道路径，默认 `/`。其他路径，以及认证失败的请求，一律返回 404 |
| `--cert`, `--key` | `-l` 直接使用 TLS 时的证书和私钥 |
| `-t, --token` | 可选的认证 token，两端必须一致；不指定就不认证 |
| `-q, --queue` | 发送队列长度，单位是数据报，默认 256，满了就丢 |
| `--retry` | 断线后多少秒重连，默认 1 |

`tun2udp.py`：`-i` TUN 设备名，`-l` 本地 UDP 地址，`-p` 对端（udp2http）地址。

建议两端都用 `-p` 固定本地对端，这样即使本地还没有发出过数据，也能收到对端发来的数据报。

## 已知限制

- **乱序**：同一条连接的数据报可能分散在不同的通道上，到达顺序会被打乱。上层的 TCP 能处理乱序，但吞吐量会受影响。
- **目前只有 WebSocket 通道**：POST、SSE 这类通道还没有实现。
- **卡住的通道扣住的数据**：除了手上的那个数据报，还包括已经写进 aiohttp 和内核发送缓冲区的数据。这些数据要么在通道恢复后迟到，要么随通道断开而丢失。
- **点对点**：一套 udp2http 只对应一个对端，不做多对端的路由。
