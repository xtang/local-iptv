# local-iptv

[![Go](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)
[![Zero Dependencies](https://img.shields.io/badge/Go%20Deps-Zero%20(stdlib%20only)-blue)](#)

> **让家里老人用手机大字号网页一键遥控普通电视看直播**：手机不拉流、不解码、随时锁屏不中断；所有脏活累活（M3U 多源维护、FFmpeg 转封装、DLNA/UPnP 投屏控制）全部收口到局域网 Linux 小主机 / NAS 上。

## 为什么做这个项目？

很多家庭的旧电视（或接了廉价无线投屏器如绿联/同屏器的电视）不方便装第三方播放器，市面上的 IPTV App 对长辈又过于复杂。`local-iptv` 把手机变成一个**极简适老化局域网遥控器**：

```mermaid
flowchart LR
    Phone["老人手机浏览器 / 桌面图标\n大字号按钮 · 锁屏不断播"] -->|普通 HTTP 请求| Server["Linux 主机 / NAS (Docker host)\nGo 单二进制 + FFmpeg"]
    Server -->|"1. SSDP 发现 + SOAP 控制\n(Stop / SetAVTransportURI / Play)"| DMR["电视 / DLNA 投屏器\n(MediaRenderer)"]
    DMR -->|"2. 拉干净的本地 HTTP 流\n/stream/{id}.ts?sid=N"| Server
    Server -->|"3. FFmpeg 纯转封装\n(-c copy -f mpegts)"| Upstream["本地运营商 IPTV (udpxy)\n或自定义 M3U 源"]
    DMR -->|HDMI| TV["电视全屏播放"]
```

## 核心特性

* **适老化手机遥控界面 (`/`)**
  * 超大高对比度按键、彩色分区与顶部快捷跳区、支持一键切换 **「标准大字 / 特大字单列」**（持久化记忆）。
  * 安卓触觉震动反馈、大白话状态提示、底部常驻大红 **「停止电视播放」** 按钮，点台后手机可立即锁屏。
* **针对廉价硬件 DLNA 投屏器的深度避坑**
  * **正确处理 `HEAD` 探测**：直接返回标准 `video/mp2t` 与原始大小写 DLNA 响应头（`transferMode.dlna.org`、`contentFeatures.dlna.org`），不误启 FFmpeg。
  * **生产者-消费者环形缓冲**：扛住硬件投屏器常见的“先短连 `GET` 探测 → 断开 → 300ms 后正式重连”行为，避免反复重启 FFmpeg。
  * **GOP 关键帧瞬发预缓冲**：精确定位 MPEG-TS `PAT (PID 0x0000)` 关键帧起点，投屏器一连上即瞬间灌满首帧解码缓冲。
  * **并行预热 + 切台**：后台启动 FFmpeg 的同时立即发送 `SetAVTransportURI`，把投屏器初始化耗时与上游拉流重叠。
  * **完整转义 `DIDL-Lite` + 自动重连 SSDP**：SOAP 失败自动重新扫描局域网刷新 `controlURL`；串行切台防连点卡死。
  * **空闲自动回收**：电视关机/断连超过宽限期（默认 12 秒）自动杀掉 FFmpeg，杜绝后台偷跑流量。
* **频道聚合与故障自动切换**
  * 支持本地 M3U 文件与远程 M3U URL，自动归一化合并同名频道为多备用源，支持按需音频转码 AAC（解决 AC3/MP2 有画无声问题）。
  * 后台并发 HLS 切片级探活测速，失效源自动冷却降权并无缝切换备用源。
* **XMLTV 节目单（EPG）与重点赛事提醒**
  * 支持配置标准 XMLTV（`.xml` / `.xml.gz`）节目单，在频道按键下方精简展示当前正在播出的节目名，告别“开盲盒”。
  * 支持自定义关键词提醒（如乒乓球、WTT、足球等）：命中正在播出的节目时顶部弹出醒目一键直达卡片，命中今日稍后节目时显示简洁时间预告，无匹配时自动隐藏不干扰界面。
* **持久化观看时长统计 (`/stats` & `/api/history`)**
  * 独立于老人遥控页，持久化记录每个频道的有效观看时长、按天汇总与实际使用线路至 `data/watch_history.jsonl`。
* **零外部 Go 依赖 & 开箱即测**
  * 100% Go 标准库编译，单容器部署；内置 `test://bars` 720P 彩条测试流，不配任何直播源也能立刻验证电视 DLNA 投屏链路。

---

## 快速开始（Docker 推荐）

> **注意**：SSDP 局域网设备发现依赖 UDP 组播（`239.255.255.250:1900`），Linux 宿主机请务必使用 `network_mode: host`。若在 macOS 上运行，建议直接 `go run ./cmd/server` 裸跑（Docker Desktop on macOS 的 host 网络无法穿透物理网卡组播）。

### 1. 准备配置文件

```bash
git clone https://github.com/xtang/local-iptv.git
cd local-iptv

cp configs/config.example.json configs/config.json
cp configs/channels.example.m3u configs/channels.m3u
mkdir -p data
```

按需编辑 `configs/channels.m3u`（填入你家合法的本地运营商 IPTV 组播 `udpxy` 地址或合规 M3U 播放列表）和 `configs/config.json`。

### 2. 启动容器

```bash
docker compose up -d --build
```

*(若要挂载本地 `channels.m3u`，在 `docker-compose.yml` 的 `volumes` 中加上 `./configs/channels.m3u:/config/channels.m3u:ro` 即可。)*

### 3. 测试投屏链路

1. 用手机或电脑浏览器打开：`http://<你的主机IP>:8080`
2. 即使还没填任何外部频道，直接点页面里的 **「测试彩条 演示」** 即可验证 DLNA 自动发现与电视出画！
3. 把 `http://<你的主机IP>:8080` 通过安卓手机浏览器 **“添加到主屏幕”**，即可生成桌面「看电视」图标。
4. 观看时长统计后台地址：`http://<你的主机IP>:8080/stats`

---

## 配合家庭运营商 IPTV 组播（推荐）

如果你的家庭宽带开通了运营商 IPTV 并在路由器/软路由上运行了 `udpxy`（例如 `http://192.168.1.1:4022/rtp/239.x.x.x:8000`），直接把该列表写进 `configs/channels.m3u` 即可获得**零外网延迟、50fps 原生满血画质、永不失效**的最佳体验。

---

## 配置项说明 (`configs/config.json`)

支持标准 JSON 及 `//` 单行注释，也支持环境变量覆盖（`IPTV_CONFIG`、`IPTV_LISTEN_ADDR`、`IPTV_ADVERTISE_HOST`、`IPTV_DLNA_INTERFACE`、`IPTV_DLNA_DEVICE`、`IPTV_DLNA_LOCATION`、`IPTV_HISTORY_PATH`、`IPTV_TRANSCODE_AUDIO`）。

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `listen_addr` | `:8080` | HTTP 服务监听地址 |
| `advertise_host` | `""` | 发送给投屏器的本机局域网 IP；留空则自动按路由探测与投屏器同网段的出口 IP |
| `history_path` | `/data/watch_history.jsonl` | 观看时长统计 JSONL 文件路径 |
| `dlna.device_name_contains` | `""` | 按设备名称关键字匹配目标投屏器（如 `UGREEN`、`SONY`）；留空选首个发现的设备 |
| `dlna.location_url` | `""` | 可选静态设备描述 XML 地址，SSDP 扫不到时兜底 |
| `dlna.interface` | `""` | 指定 SSDP 绑定的物理网卡（如 `eth0`）；留空自动扫描所有物理局域网网卡 |
| `dlna.play_delay_ms` | `50` | `SetAVTransportURI` 到 `Play` 的间隔毫秒数 |
| `stream.idle_grace_sec` | `12` | 所有拉流客户端断开后保留 FFmpeg 的宽限秒数（扛重连，超时自动杀进程） |
| `stream.transcode_audio` | `false` | 全局开启仅音频转码 AAC（`-c:v copy -c:a aac`）；也支持在单个频道上单独开启 |
| `stream.ipv4_only` | `true` | 过滤纯 IPv6 字面量流地址；若宿主机具备公网 IPv6 可设为 `false` |
| `sources.m3u` | `[]` | M3U 本地路径或 HTTP/HTTPS URL 列表 |
| `sources.favorite_channels` | `[]` | 展示在遥控首页的精选频道顺序、分组（`section`）、别名匹配（`match`）及手动高优源（`manual_urls`） |
| `epg.urls` | `[]` | 可选 XMLTV（`.xml` / `.xml.gz`）节目单地址列表，留空则关闭节目表展示 |
| `epg.highlight_label` | `重点节目` | 命中高亮关键词时顶部提醒卡与角标显示的标签文字（如 `乒乓球`） |
| `epg.highlight_keywords` | `[]` | 节目名高亮提醒关键词列表（不区分大小写，如 `["乒乓", "WTT"]`） |

---

## 真机调试探针 (`local-iptv-probe`)

容器内同时内置了命令行探针，方便单独排查局域网 DLNA 设备与兼容性：

```bash
# 扫描局域网内支持 AVTransport 的 DLNA 渲染器
docker exec local-iptv local-iptv-probe scan

# 直接推送内置 720P 彩条 + 440Hz 音频测试流到投屏器，并实时打印设备状态与 HTTP 请求头
docker exec local-iptv local-iptv-probe cast -url test://bars

# 如果投屏器有画面无声音，可测试强制音频转码 AAC
docker exec local-iptv local-iptv-probe cast -url test://bars -transcode-audio
```

---

## HTTP 接口一览

* `GET /`：适老化大字号遥控网页
* `GET /stats`：观看时长统计可视化页面
* `GET /stream/{id}.ts`（支持 `HEAD` / `GET`）：MPEG-TS 直播代理流
* `GET /api/channels`：频道列表
* `GET /api/epg`：当前在播节目与今日高亮预告（XMLTV EPG）
* `POST /api/channels/refresh`：无感后台刷新并重测频道源
* `GET /api/status`：当前播放状态与已发现的 DLNA 设备
* `POST /api/play`（`{"id": "cctv1"}`）：切换并投屏指定频道
* `POST /api/stop`：停止电视播放并清理 FFmpeg
* `POST /api/devices/rescan` / `POST /api/devices/select`：重新扫描或切换目标 DLNA 设备
* `GET /api/history?days=30`：观看时长统计 JSON 数据

---

## 本地开发与测试

需要本地安装 Go 1.26+ 与 `ffmpeg`：

```bash
go vet ./...
go test -v -race ./...
go run ./cmd/server -config configs/config.example.json
```

---

## 免责声明与开源协议

* 本项目仅为**局域网媒体流代理与 DLNA 遥控工具**，不内置、不提供、不托管任何电视直播源或受版权保护的媒体内容。请仅接入您拥有合法观看权限的本地运营商 IPTV 或合规媒体流。
* 本项目基于 [MIT License](./LICENSE) 开源。
