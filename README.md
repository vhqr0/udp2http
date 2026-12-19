# udp2http

在若干条 HTTP 通道上传输 UDP 数据报，构成一条点对点的**不可靠数据报管道**。

## 思路

```
TUN ⇄ tun2udp ⇄ (本地 UDP) ⇄ udp2http ⇄ (若干 HTTP 通道) ⇄ udp2http ⇄ (本地 UDP) ⇄ tun2udp ⇄ TUN
```

- **管道只传数据报，不保证可靠**：队列满了就丢掉最旧的数据报，在队列里等太久的数据报也会在发送前丢弃，通道断了，里面的数据报也丢。可靠性交给上层协议，比如 TUN 里应用自己的 TCP，或者 WireGuard、KCP、QUIC 等。中间层只负责尽力传送，这就是端到端原则。
- **所有通道共享一个发送队列，按拉取方式工作**：每条通道发完一个数据报，才取下一个。快的通道自然传得多；一条通道卡住时，只扣住手上那一点数据，其他通道照常工作。不需要会话、序号、重传，也不需要检测通道是否卡住。
- **通道就是普通的 HTTP**：双工的 WebSocket，或者单向的上行、下行通道任意组合（见下文）。可以直连，也可以经过自己的 CDN 或反向代理；可以同时连接多个入口。认证在通道建立时用 `Authorization` 头做一次，是可选的。数据报本身不再校验，安全由通道的 TLS 保证。
- **本地接口是 UDP 端口**：任何基于 UDP 的东西都能直接跑在上面。需要三层网络时，用 `tun2udp` 把 TUN 接到这个端口上。

## 通道类型

| | 双工 | 上行 | 下行 |
|---|---|---|---|
| WebSocket 长连接 | `ws` | `ws-up` | `ws-down` |
| HTTP 流式长连接 | `stream` | `stream-up` | `stream-down` |
| SSE 长连接 | | | `sse` |
| 短请求 | | `packet-up` | |

- **`ws` 系列**：WebSocket，一条消息一个数据报。中间设备支持 WebSocket 时首选。
- **`stream` 系列**：chunked 的请求体做上行，chunked 的响应体做下行。`stream` 用一个 POST 同时做两个方向，`stream-up` 是一个只上行的长 POST，`stream-down` 是一个只下行的长 GET。没有 WebSocket 时用；中间设备不缓冲时效率最高。
- **`sse`**：`text/event-stream`，数据报转成 base64。中间设备会缓冲普通响应时用，多约 33% 的开销。
- **`packet-up`**：每批数据报一个 POST，复用连接，连接失效时立即重试一次。任何地方都能通过，在 HTTP/2/3 上应该是首选的上行方式。
- 单向的通道，比如 `ws-up`、`ws-down`，适合上下行分开走不同入口的场景。

- 字节流类型的通道用 2 字节长度前缀分帧，空帧用作心跳；SSE 用注释行做心跳。
- 单向通道不需要两两配对：上行通道从共享队列取数据，下行通道把收到的数据交给本地，所以可以任意组合，比如两条 `packet-up` 加一条 `sse`。
- 方向都是从主动连接的一端看的。`ws-up` / `ws-down` 通过 `X-Channel-Mode` 头（`up` / `down`）告诉服务端，服务端就不会在这条连接上发送数据（或者忽略收到的数据）。
- 服务端在同一个路径上接受所有类型：带 `X-Channel-Mode: duplex` 的 POST 是 `stream`，其他 POST 是上行，WebSocket 升级请求是 `ws` 系列，`Accept: text/event-stream` 是 `sse`，其余 GET 是 `stream-down`。
- **僵尸通道的处理**：对端突然消失（断网、NAT 映射过期）时，旧连接可能半死不活，却还在从共享队列取数据。
  - 除 packet-up 以外的通道都是长连接，每条带一个固定的 `X-Channel-Id`，重连时沿用。服务端收到相同 ID 的新连接，就关掉旧的那条。
  - packet-up 的每个 POST 都当作独立的短请求，不管底下的连接怎么复用，都不带 ID，也不会变成僵尸。
  - 所有连接都设置了 `TCP_USER_TIMEOUT`，发送卡住时也有超时，都是 20 秒。对端不再回来时，僵尸通道最多 20 秒左右就会被清掉。
- 对长连接类的通道，用 HTTP/1.1 没问题，甚至更合适：每条通道各占一条连接，一条卡住不影响其他。HTTP/2 会把多条通道复用到同一条连接上，反而又带回了共享的队头阻塞。
- **`stream` 需要全双工**：服务端先返回响应头，再一边读请求体一边写响应体。不少 CDN 和反向代理要等请求体收完才转发，这时 `stream` 就用不了，只能拆成 `stream-up` 加 `stream-down` 或 `sse`。
- **packet-up 在 HTTP/2/3 上的优势**：每个请求是一个独立的流，多个请求复用同一条连接，不用每批都握手。每个请求都很短，不存在僵尸问题，卡住的请求超时了就丢掉，不影响下一批。HTTP/3 上流之间也没有队头阻塞。所以长连接类通道适合 HTTP/1.1，packet-up 适合 HTTP/2/3。

## 推荐组合

| 组合 | 兼容性和流量特征 | 效率（当前实现，HTTP/1.1） |
|---|---|---|
| `packet-up` + `sse` | 最好：最普通的请求，任何中间设备都能过，HTTP/1.1–3 都能用 | 最低：上行每批一次往返，下行多约 33% 开销 |
| `ws` | 较好：大多数 CDN 支持，但 WebSocket 升级是明显特征，基本只能跑在 HTTP/1.1 上 | 最高 |
| `stream` | 最差：要求中间设备支持全双工 | 高 |

- **经过严格的 CDN、或者更在意流量特征时**：用 `packet-up` + `sse`。中间设备不缓冲响应时，下行可以换成 `stream-down`，省掉 base64 开销。
- **链路支持 WebSocket、更在意效率时**：用 `ws`。
- **直连、或者在自己可控的反向代理后面**：`stream` 也可以用。
- **换成支持 HTTP/2/3 的实现以后**：`packet-up` 的请求能复用连接，上行吞吐不再是问题，`packet-up` + `sse`（或 `stream-down`）会成为各方面都最好的默认组合。

## 组成

- `udp2http.py`：本地 UDP 端口和 HTTP 通道之间的桥，支持上面五种通道。既能作为客户端主动建立通道（`-c`），也能作为服务端接受通道（`-l`），两种角色可以同时使用。依赖 aiohttp。
- `tun2udp.py`：TUN 设备和 UDP 之间的桥，一个 IP 包对应一个数据报，只支持 Linux。明文模式只依赖标准库；可选的加密（`-k`）需要 cryptography，可以不经过 udp2http，两端直接走 UDP。

## 安装

```sh
pip install aiohttp
pip install cryptography   # 只在 tun2udp 用 -k 加密时需要
# 或
uv sync --extra crypto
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

`-c` 的格式是 `[类型=]URL`，不写类型就是 `ws`。比如不用 WebSocket，上行用 POST、下行用 SSE，分别走不同的入口：

```sh
python3 udp2http.py -u 127.0.0.1:5001 -p 127.0.0.1:5000 \
    -c packet-up=https://a.example.com/tunnel -c sse=https://b.example.com/tunnel -t TOKEN
```

两端只要连到同一个服务端（或者转发到同一个服务端），上下行走哪个入口都可以。

服务端的 `-l` 一般放在 nginx 或 CDN 后面，由它们终结 TLS 并转发请求。用 nginx 时注意支持 WebSocket 升级，并关闭请求和响应的缓冲（`proxy_request_buffering off`、`proxy_buffering off`），否则流式通道会被卡住。需要直连 TLS 时，可以加 `--cert` 和 `--key`。

### 2. 在上面跑代理

把需要代理的流量直接发往对端的 TUN 地址即可。比如用 [clj-nproxy](https://github.com/vhqr0/clj-nproxy)：服务端在 `10.0.1.2` 上监听 trojan，客户端按域名分流，把需要代理的流量交给这个出站：

```clojure
{:type :proxy
 :net-opts {:type :tcp :host "10.0.1.2" :port 1080}
 :proxy-opts {:type :trojan :password "..."}}
```

trojan 不需要等待服务端的应答，比 socks5 每条连接少两个 RTT。TUN 上只需要对端这个小网段的路由，不用改默认路由，也不用改 DNS。

### 3. 不经过 HTTP：两个 tun2udp 加密直连

网络干净、UDP 能用时，可以不用 udp2http，两端的 tun2udp 直接通过 UDP 加密通信。性能更好，流量特征则是加密的 UDP。

```sh
pip install cryptography

# 服务端：被动接受，对端地址跟随最后一个合法的包（客户端换网络也能跟上）
python3 tun2udp.py -i tun0 -l 0.0.0.0:5000 -a -k PASSWORD
# 客户端
python3 tun2udp.py -i tun0 -l 0.0.0.0:5000 -p server.example.com:5000 -k PASSWORD
```

- 加密用 ChaCha20-Poly1305，密钥由共享密码经 scrypt 派生。每个包多 44 字节，TUN 的 MTU 设成 1400 以下就够了。
- 会拒绝：认证不通过的包、时间和本地相差超过 `-w` 秒（默认 30）的包、窗口期内重复的包（防重放），以及自己发出又被反射回来的包。两端的时钟要大致同步。
- 没有握手，也没有前向保密：密码泄露的话，录下来的流量都能被解密。要更强的安全性，可以直接用 WireGuard。
- 走 udp2http 时不需要 `-k`，通道的 TLS 已经负责了加密。

### 4. 直接承载其他 UDP 协议

不用 `tun2udp`，也可以把其他 UDP 程序直接对接到 udp2http 的本地端口上。比如 WireGuard：客户端把 peer 的 endpoint 设为 `127.0.0.1:5001`；服务端 udp2http 的 `-p` 设为 WireGuard 的监听端口。

## 参数

`udp2http.py`：

| 参数 | 说明 |
|---|---|
| `-u, --udp` | 本地 UDP 地址，默认 `127.0.0.1:5001` |
| `-p, --peer` | 固定的本地对端，只接收和发送给它。不指定时，发给最后一个发来数据的地址 |
| `-c, --connect` | 主动建立的通道，格式 `[类型=]URL`，可重复；类型默认 `ws` |
| `-n, --channels` | 每个 `-c` URL 的通道数，默认 1 |
| `-l, --listen` | 接受通道的 HTTP 地址，可重复；每个地址上都能同时接受任意多条通道 |
| `--path` | 通道路径，默认 `/`。其他路径，以及认证失败的请求，一律返回 404 |
| `--cert`, `--key` | 证书和私钥；指定后所有 `-l` 地址都使用 TLS |
| `-t, --token` | 可选的认证 token，两端必须一致；不指定就不认证 |
| `-q, --queue` | 发送队列长度，单位是数据报，默认 256，满了丢掉最旧的 |
| `-a, --max-age` | 数据报在队列里最多等待的秒数，默认 1；超时的在发送前丢弃，0 表示不限制 |
| `--retry` | 首次重连前等待的秒数，默认 1；之后每次失败加倍，连上后恢复初始值 |
| `--retry-max` | 重连间隔的上限，默认 3600 秒 |

`tun2udp.py`：`-i` TUN 设备名；`-l` 本地 UDP 地址；`-p` 对端地址（udp2http 或远端的 tun2udp）；`-a` 被动接受，对端地址跟随最后一个合法的包；`-k` 共享密码，开启加密；`-w` 允许的时钟偏差秒数，默认 30。`-a` 不配 `-k` 时，只应监听本机地址。

建议两端都用 `-p` 固定本地对端，这样即使本地还没有发出过数据，也能收到对端发来的数据报。

## 已知限制

- **乱序**：同一条连接的数据报可能分散在不同的通道上，到达顺序会被打乱。上层的 TCP 能处理乱序，但吞吐量会受影响。
- **目前只有 HTTP/1.1**：aiohttp 不支持 HTTP/2/3。HTTP/1.1 上一条连接同时只能有一个请求，packet-up 每批数据都要等上一个请求的往返，吞吐有限，大流量的上行最好用 `ws` 或 `stream-up`。
- **单向通道需要两端搭配**：比如只开了上行通道，对端发来的数据报就没有通道可走，会在对端的队列里被丢弃。
- **卡住的通道扣住的数据**：除了手上的那个数据报，还包括已经写进 aiohttp 和内核发送缓冲区的数据。这些数据要么在通道恢复后迟到，要么随通道断开而丢失。
- **点对点**：一套 udp2http 只对应一个对端，不做多对端的路由。
