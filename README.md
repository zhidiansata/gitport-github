# gitport-github

Windows 本地 GitHub 加速代理（中国大陆访问 GitHub 用）：按 `routes.json` 给 GitHub 系域名选 IP，可选 MITM 纠错，可选接管浏览器 PAC 与 git。

## 为加速做了什么

| 慢的原因 | 做了什么 | 效果 |
|---|---|---|
| 域名解析被干扰，返回假地址，连到假服务器 | 内置真实 IP 表（routes.json）跳过解析，直连表内 IP；候选按实测建连延迟升序——每次拨号自动回流，失败自动降权，测速按钮提供重启后的初始基线；游标驻留的 IP 优先 | 干扰免疫，首连落在实测最快 IP |
| 边缘 IP 迁移、部分 IP 间歇不可达 | 拨号失败游标作废，下个请求自动换健康候选——不建时间冷却，误伤好 IP 的代价比浪费一次拨号大；实测建连延迟持续回流排序 | 失效 IP 顶多耽误一次拨号，好 IP 自动回流 |
| 握手第一段明文里的目标字段触发针对性干扰——TCP 通了，TLS 完不成（不开 MITM，透传） | 握手消息拆 2~3 段、隔随机时间发送——真名保留，分片让干扰拼不齐 | 干扰窗口期连接照样建立——一切加速的前提 |
| 同上（开 MITM） | 池内握手**不发 SNI**、不校验上游证书，握上即用——没有目标字段可拦 | 干扰不适用；连接建立完全不受窗口期影响 |
| 一页十几个域名各建各的 TLS 连接，一排握手串行等待 | 同 IP 只建一条 HTTP/2 连接多路复用（:authority 区分目标）；并发建连按 IP 仲裁，只放一个去拨 | 握手次数从按域名计降到按 IP 计，冷启动大幅缩短 |
| 单连接上并发流互相争抢；空闲连接被服务端回收，下次重握手 | 每 IP 恒 1 条通道，流排队由 h2 服务端配额调度；闲置 20 秒销毁 | 不养僵尸连接，并发不失控 |
| 发版日全部 js/css/字体换新哈希 URL，全网抢拉 + 网络波动，极慢 | 同 URL 只拉一次（并发的重复请求等首拉结果）；拉取与浏览器解耦，页面关了也拉完入库；之后本地磁盘回放 | 发版日只慢一波，整个版本周期资产零网络 |
| api.github.com 上游 75% 是埋点和心跳，真请求被挤在后面 | 四类遥测本地读掉回 204，零字节发往 GitHub | api 上游归零，真请求显著变快 |
| release 附件单条连接拉取，跨境单流只有几百 KB/s | 直连 + 镜像同台起跑：各领一段实测 3 秒，按预计完成时间（ECT）认准主力，其余缺口均分 32 份并发；主力无进展 2 秒由 ECT 次小顶上（从磁盘缺口重推，不从头），按偏移拼回完整文件 | 总吞吐贴最快链路，不被单条慢链路拖死 |
| codeload 压缩包不认 Range，切段全灭 | 探路先滤掉不支持分段的镜像；真不支持时多源各发一个普通 GET，首帧先到者赢、其余掐断，赢家一条流写到底 | 不认 Range 的包也吃到多源竞速 |
| 镜像站时好时坏，固定顺序轮询反复撞死镜像 | 起跑 3 秒按预计完成时间（ECT）认准主力，无进展 2 秒自动由 ECT 次小顶上；运行期不淘汰来源，每单下载全员重新参选 | 可用时不空耗，不可用时不傻等（工作台日志看得见谁在摸鱼） |
| 部分请求浏览器没主动要压缩，白多传字节 | github.com / api.github.com 强制 br,zstd,gzip,deflate 四档协商（客户端声明接受才强制）：仓库页 327KB → 44.5KB；其余放行原生编码 | 传输量降约 7 倍 |

另有两件不图快的事：githubassets / viewscreen 资产入库——同 URL 只拉一次、与浏览器解耦（页面关了也拉完入库），只是不让重复拉白占网络；不写 hosts、不写 `sslVerify`、不需要管理员——卸载零残留。

## 缺点

- 这是 GitHub 加速器，不是全局代理：非 GitHub 域名只放行 443 隧道，其余一律 `502`
- 镜像无内容校验：流式转发无法既校验又实时交付，单家镜像只能污染自己负责的那段
- 页面快照与库存明文落盘，隔离只靠 ACL
- 半开放 443 隧道：本机任意进程可把它当"任意公网 443"的转发器；内网与环回已被 bogon 过滤挡住
- 仅 Windows，依赖 BoringSSL 本地编译
- 仓库不附基准数据，代码注释里的实测数字都来自作者环境

## 跑起来

```
gitport-github.exe [-port 7810] [-webui 7811] [-tray] [-headless]
```

| 参数 | 含义 |
| --- | --- |
| `-port` | 代理端口，默认 7810 |
| `-webui` | 工作台端口，默认 7811 |
| `-tray` | 启动即最小化到托盘 |
| `-headless` | 无窗口无托盘，只跑代理与工作台 |

代理与工作台都只绑 `127.0.0.1`。第二次启动不会重复起进程，会把已在运行的窗口唤出。

**首启的接管开关都是关的**：程序会起代理，但不动系统设置。要么在界面上打开开关，要么自己把软件代理指到 `127.0.0.1:7810`。

## 开关

| 开关 | 默认 | 打开后写什么 | 怎么撤 |
| --- | --- | --- | --- |
| 分流接管 | 关 | WinINET 连接级 PAC + `AutoConfigURL` → 本地 `proxy.pac`；同时接管 git 全局 `http.proxy`/`https.proxy` 与 6 个 GitHub 域的 `sslCAInfo` | 关开关或退出程序：只还原自己写的那条，别家的不动 |
| MITM | 关 | 把 `ca.crt` 装进**当前用户**受信任根 | 证书管理器里删除 `GitPort Root`；`ca.key` 在 exe 目录 |
| 关窗到托盘 | 关 | 关窗口不退出 | 关掉即可 |
| 开机自启 | 关 | `HKCU\...\Run` 一项（`"exe路径" -tray`） | 关掉即删 |

`ca.key` 权限收紧到当前用户；收紧失败会删掉私钥并禁用 MITM，不会降级硬跑。

## 配置

与 exe 同目录。两个文件每个键的语法、默认值与手改须知见 [docs/CONFIG.md](docs/CONFIG.md)。

- `settings.json`：开关、镜像注册表（含用法模板）、压缩能力实测表、串发游标、还原备份。严格校验：字段类型写错或 JSON 语法错就报错说明原因，本次用默认设置运行并拒绝写盘，不改原文件、不自动清洗；改好重启即恢复。
- `routes.json`：`ips`（IP + 实测延迟 + ECH 钥匙铺域名 + 服务的域名）、`content` 名单（通配+括号排除）与 `intentTable`（分诊表：拦截/下载/缓存/分片四键，人手可改）构成二部图；可直接手改。
  - content 名单内：竞速（全部候选一 IP 一腿并发、首胜即收）
  - 其余：串发（游标起步只拨游标，失败作废重选，成功驻留）
- `mirrors`（settings.json 内）：镜像链，10 家内置，可按条停用；新镜像自动做用法试探。

每 IP 恒 1 条 h2 连接（多通道就换 IP），闲置 20 秒焚毁。这些是写死的常量，不是可调项。

## 镜像

首次安装内置 10 家（可按条停用）：

```
gh-proxy.org          gh-proxy.com          ghgo.de5.net
gh.meali.top          gh.dpik.top           ghproxy.icu
v4.gh-proxy.org       v6.gh-proxy.org       cdn.gh-proxy.org
axisnow.gh-proxy.org
```

- 只对 `GET`（不带 Range）的下载类路径（codeload/objects/release-assets 等）生效；HEAD、API 与会话域不走镜像。
- 发请求前现造新头：浏览器 UA、无 Cookie / Authorization / Referer。账号凭据不外流。
- **校验只到结构**：状态码 200/206、非网页/JSON、不带压缩头、206 起点为 0 且各流起点不漂移。**没有内容哈希。**
- 后果：单家镜像只能污染自己负责的那段（压包解压会报 CRC 错，exe 可能不报）；只有一家可用时等于单源完整替换；全部段受控时与单源无异。

要彻底归零只有一条路：下载后自己核对官方 SHA256 / GPG。不核就把镜像停用，代价是跨洋大文件变慢。列表本身会过期——公共镜像随时失效；运行期不再自动淘汰，抢不到活的一眼可见（工作台日志），停用走面板按条停用。

## 文件

```
ca.crt / ca.key    本地 CA
settings.json      开关与备份
routes.json        路由表与镜像链
.cache/            cache.db（SQLite 缓存库）、下载临时文件夹 tmp、crash.log
```

启动会打一行分段耗时（配置 / 路由表 / CA / 代理）；仅 headless 模式回显到 stdout，GUI 模式不输出。运行日志只在 WebUI 内存中查看，磁盘上仅崩溃时写 `.cache/crash.log`。

## 测试

```
cargo test                    # 全量（195 例；5 例真实联网测试默认 ignored）
cargo test pool::             # 只跑某模块（按路径过滤）
```

测试集中在 `src/tests/`，目录与被测模块一一镜像（如 `src/tests/server/mitm/cache/store.rs` 测 `src/server/mitm/cache/store.rs`）；测试专用导入走 `#[cfg(test)]` 门，不进 release。路由表/串发表这类进程级全局态的跨用例串行靠 `TEST_LOCK`（见 `src/pool/mod.rs`）。新增测试放镜像目录对齐模块，别散进业务文件。

## 构建

```
cargo build --release
cargo test
```

仅 Windows + BoringSSL 本地编译。换机器必须核对 `.cargo/config.toml`（文件头注释写全了缘由）：

- `[env]` 四个 `CC`/`CXX` 变量 → 本机 clang-cl.exe 路径（原生 MSVC 的 cl.exe 在项目子树内被构建脚本拉起会报 D8050/LNK1104，clang-cl 不受影响）
- `INCLUDE`/`LIB` → 完好的 MSVC 工具集（v143）与 Windows SDK 路径
- `CMAKE_GENERATOR = "Ninja"`，且 `ninja.exe`/`nasm.exe` 在 PATH
- `[profile.dev.package.boring-sys]` 的 `opt-level = 1` + `debug = 0` 是修 /MDd 链接错的补丁，别删

缓存体系全解（取/存/管怎么配合、保鲜与清扫、日志判读）见 [docs/CACHE.md](docs/CACHE.md)；下载器全解（探路/切片/派发/加速/落盘、失败与取消、日志判读）见 [docs/DOWNLOAD.md](docs/DOWNLOAD.md)；术语速查（每个机制词的大白话 + 全部边界数字与代码常量对齐）见 [docs/GLOSSARY.md](docs/GLOSSARY.md)。
