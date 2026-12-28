# Binance Square Live Studio · 币安广场生态本地控制台

> **⚠️⚠️⚠️活不起了，求老板打赏：USDT · TRC20 == TPJSPviHoXFsPfnjzmTbAZxpJNYvkVGksR⚠️⚠️⚠️**

```text
TPJSPviHoXFsPfnjzmTbAZxpJNYvkVGksR
```

---

**纯匿名游客版**币安广场（Binance Square）音频直播与内容生态本地 Web 控制台。**无需登录任何币安账号**，零前端构建步骤，开箱即用支持**音频直播间游客极速进房与常驻保活**、**主播开播自动值守监控**、**广场帖子 / 长文 / 视频 / 回放浏览量增长**以及 **HTTP 代理池多 IP 分流**。

---
<img width="3840" height="1907" alt="image" src="https://github.com/user-attachments/assets/a3f5f0b0-b24b-42b7-9ce9-9106a466bc84" />


## 核心特性

- **原版 4 步极速进房 & 0 浏览器常驻保活**
  - **数据包常驻模式（默认）**：基于共享无头 Chrome + 多无痕上下文并发领票，逐席位注入独立现代桌面 Chrome UA、无符号随机硬件指纹熵与独立 `bnc-uuid`；**全员领票完成后立即关闭全部 Chrome（稳态保活期 0 浏览器进程驻留，极低内存占用）**。
  - **单连接双频焊死保活**：严格按 `room-detail-with-token` → `ENTER_LIVE_V2` → `square-im` WebSocket `OPEN` → `HTTP join_group` → `1001/4301/4303` 首帧顺序入组；连接后每 `~5s` 发送 `101` ping（`30s` 无真实服务端回帧自动判死重连）、每 `~10s` 发送 `1001 + 4303`（自动携带服务端 `4304` 推送的真实麦位 `hash`），识别 `2002` 挤线自动退避换新身份补领。
  - **运行中秒级热调人数**：同一房间运行中无需重启任务，直接在看板修改目标人数即可 1 秒内动态扩容补领或百毫秒级并行缩容退房。
- **主播开播自动值守监控**
  - 支持直接粘贴主播主页链接、`/cpro/` 分享链、`/cspa/` 直播链、`@用户名` 或 `squareUid`。
  - 采用公开接口双核验真开播（过滤取消态与假在播），开播自动拉起数据包模式进房，下播或到达设定的监控有效天数后自动停挂；内置网络瞬断防误判下播与异常崩溃退避冷却保护。
- **广场帖子 / 视频 / 回放浏览量增长**
  - 全面兼容短帖（`/cpos/`、`/square/post/`）、长文（`/cart/`、`/square/article/`）、视频（`/cvid/`、`/square/video/`）与直播回放（`/cspr/`、`/square/audio/replay`）。
  - 内置 128MB 静态 JS/CSS 内存秒回缓存，放行一阶曝光埋点接口，严格以捕获目标内容真实曝光信标（`sa.gif` HTTP `200`）作为关页门闩，并在尾盘预留异步落库结算窗口防止超发空跑。
- **全局 WAF 种子滚动接力 & HTTP 代理池**
  - 直播挂机与帖子访问共享鲜活 `aws-waf-token` 自动滚动续种；无头运行若触发 AWS WAF（HTTP `202`）挑战，自动单飞弹出 **1 个**有头窗口交由人工点击验证，通过后全并发通道自动接力恢复。
  - 支持配置多条 HTTP 代理（`host:port`、`host:port:user:pass` 或 `http://user:pass@host:port`），启用后进房握手并发自动放宽，且所有前端展示、状态文件与日志全程对代理账密和会话凭证脱敏。

---

## 环境要求

1. **Node.js**：`>= 18.0.0`
2. **Chrome 浏览器**：本机已安装 Google Chrome（自动探测系统路径或 Puppeteer 缓存浏览器；也可通过环境变量 `CHROME_PATH` 手动指定 `chrome.exe` 路径）。
3. **网络环境**：可正常访问 `www.binance.com`。
   - 注意：**请勿使用美国 IP 节点**（美区 IP 会触发币安国际站 HTTP `451` 地域限制，非验证码问题），建议使用香港、新加坡、日本、台湾等非受限地区网络或配置代理池。

---

## 快速开始（Web 控制台）

```bash
# 1. 安装依赖
npm install

# 2. 启动本地 Web 控制台（默认监听 http://127.0.0.1:8787）
npm run dashboard

# 如需自定义端口：
node binance_square_dashboard.js --port 9000
```

启动后在浏览器打开 `http://127.0.0.1:8787`（看板仅绑定本机 `127.0.0.1`，打开页面不会自动启动挂机）：

1. **挂机**：在左侧「挂机」面板粘贴音频直播间链接（支持带分享文案自动提取）或房间 ID，设置目标游客人数，点击「开始挂机」。运行中可直接修改人数并再次提交实现秒级热增减。
2. **监控**：在左侧「监控」面板填入主播主页链接或 `@用户名`，设置开播自动派驻人数、轮询间隔与有效天数，主播开播即自动进房。
3. **帖子**：在左侧「帖子」面板粘贴广场短帖 / 长文 / 视频 / 回放链接，设置目标访问量与并发路数（`1–12`）。
4. **代理**：点击顶栏「本机直连」胶囊或左侧「代理」标签可配置 HTTP 代理池，留空保存即可切回本机直连。

---

## 命令行独立用法与日常维护

除了 Web 控制台外，核心引擎也支持命令行独立运行：

```bash
# 直播间数据包模式挂机（推荐：领完票即关净浏览器，Node 原生 WS 双频保活）
node binance_square_auto_hang.js --packet --threads 100 --mint 6 47489811097497

# 指定挂机时长（秒），例如挂满 3600 秒自动退房；不传 --duration 则持续到关播或手动 Ctrl+C
node binance_square_auto_hang.js --packet --threads 50 --duration 3600 47489811097497

# 首次若需直接有头过一次人机验证
node binance_square_auto_hang.js --headed --packet --threads 1 47489811097497

# 广场帖子 / 长文 / 视频 / 回放浏览量访问
node binance_square_post_visit.js --count 50 --concurrency 3 "https://www.binance.com/zh-CN/square/post/34151664890306"
```

自检与缓存清理脚本：

```bash
# 运行直播 IM 协议编码/保活与帖子曝光信标双自检套件
npm test

# 安全清理运行残留与浏览器可再生缓存（任务运行中会自动拒绝清理；保留已过验证的 Cookie、监控列表与代理配置）
npm run clean
```

---

## 目录结构

| 文件 | 说明 |
|---|---|
| `binance_square_dashboard.js` | 本地 HTTP 控制台服务、子进程生命周期管理、房间基线对比、代理池与开播监控 API |
| `dashboard.html` | 单页 Web 控制台前端（支持深色/浅色主题切换、实时态势卡片矩阵与分通道过滤日志） |
| `binance_square_auto_hang.js` | 直播间游客挂机引擎（多无痕并发领票、静态资源内存缓存、独立硬件指纹注入、数据包常驻与在线热调人数） |
| `square_im_protocol.js` | 币安广场音频直播 IM 协议层（Protobuf 编解码、`ENTER_LIVE_V2`、`join_group`、`101/1001/4301/4303/4304` 双频保活与 `2002` 踢下线识别） |
| `live_watch.js` | 主播开播自动监控引擎（双接口核验、防抖动误停、崩溃冷却与到期自动停挂） |
| `binance_square_post_visit.js` | 广场内容浏览量引擎（多形态链接支持、静态包内存秒回、`sa.gif` 曝光信标门闩与尾盘异步落库结算） |
| `square_common.js` | 公共底座（多形态链接解析、大数 ID 精度保护、原子写文件、HTTP 解压、原生 `CONNECT` 代理隧道与全局 WAF 种子池） |
| `ua_library.js` | 现代 Windows 桌面 Chrome Reduced-UA 与 Client Hints 指纹生成库 |
| `chrome_path.js` | 本机系统 Chrome / Puppeteer Chromium 路径与主版本号自动探测 |
| `cleanup.js` | `tmp/` 运行残留清理与浏览器配置目录安全缓存瘦身工具 |

---

## 常见问题（FAQ）

- **首次启动弹出 Chrome 窗口提示人机验证？**
  正常现象。当目标接口返回 AWS WAF 挑战（HTTP `202`）时，引擎只会弹出 1 个有头浏览器窗口，请在窗口内手动完成拼图/点选验证；页面加载出直播间或帖子正文后会自动收割保存 `aws-waf-token` 种子并关闭验证窗，后续并发无需重复验证。
- **提示 `HTTP 451` 地区受限或一直无法进入页面？**
  当前出口 IP 位于币安国际站受限地区（如美国 IP 会被重定向或拦截）。请切换至港 / 新 / 日 / 台等非受限节点，或在看板「代理」页配置非美区 HTTP 代理池。
- **本地浏览器配置和代理密码会保存在哪里？**
  所有运行态文件均保存在本地 `tmp/` 与 `.chrome-profile*` 目录中（已在 `.gitignore` 中默认忽略，不会被 Git 提交）。

---

## 免责声明

本项目仅用于 Node.js 浏览器自动化、WebSocket 即时通讯协议学习与本地技术研究，严禁用于任何违反平台服务条款或法律法规的用途。使用本项目产生的一切风险与后果由使用者自行承担。

---

## 赞助与支持

如果这个项目帮到了你，欢迎打赏支持作者继续维护更新：

> **⚠️⚠️⚠️活不起了，求老板打赏：USDT · TRC20 == `TPJSPviHoXFsPfnjzmTbAZxpJNYvkVGksR`⚠️⚠️⚠️**
