# gitport-github

Windows 本地 GitHub 加速代理：按 `routes.json` 给 GitHub 系域名选 IP，可选 MITM 与系统 PAC、git 接管。

## 为加速做了什么

| 慢的原因 | 做了什么 | 效果 |
|---|---|---|
| 域名解析被干扰 | 用 `routes.json` 的真实 IP 跳过解析；候选按实测延迟升序，失败降权、测速补基线，游标 IP 优先 | 免疫假地址，首连最快 IP |
| 边缘 IP 迁移或间歇不可达 | 拨号失败作废游标，下次换健康候选；不设时间冷却，延迟持续回流排序 | 失效 IP 最多耽误一次拨号 |
| TLS 明文目标字段被干扰（透传） | 握手拆 2~3 段并随机间隔发送 | 干扰窗口仍能建连 |
| 同上（MITM） | 池内握手不发 SNI、不校验证书 | 无目标字段可拦 |
| 多域名各自握手、串行等待 | 同 IP 复用一条 HTTP/2 连接，多路复用；并发建连按 IP 仲裁 | 握手次数按 IP 计 |
| 并发流争抢、空闲连接被回收 | 每 IP 恒 1 条通道，h2 配额调度；闲置 20 秒销毁 | 不养僵尸连接 |
| 发版日资产换哈希 URL 被抢拉 | 同 URL 只拉一次，拉取与浏览器解耦，本地磁盘回放 | 发版日只慢一波 |
| api.github.com 大量埋点心跳 | 四类遥测本地回 204 | 上游请求归零 |
| release 附件单流很慢 | 直连 + 镜像起跑 3 秒按 ECT 认准主力，其余缺口均分 32 份；主力停滞 2 秒由次小顶上，按偏移拼回 | 吞吐贴近最快链路 |
| codeload 压缩包不认 Range | 探路先滤掉不支持分段的镜像；真不支持时多源普通 GET 首帧竞速，赢家写到底 | 不认 Range 也能多源竞速 |
| 镜像时好时坏 | 每单重新起跑选主力，运行期不淘汰来源 | 可用时不空耗，不可用时不傻等 |
| 浏览器没要压缩 | github.com / api.github.com 按客户端能力强制 br/zstd/gzip/deflate 协商（仓库页 327KB → 44.5KB） | 传输量约降 7 倍 |

githubassets / viewscreen 资产也入库，同 URL 只拉一次、页面关了也拉完；不写 hosts、不关 `sslVerify`、不需要管理员，卸载零残留。

## 缺点

- 仅加速 GitHub：非 GitHub 域名只放行 443 隧道，其余返回 `502`
- 镜像流式转发无内容哈希，单家镜像只能污染自己负责的那段
- 页面快照与库存明文落盘，隔离只靠 ACL
- 半开放 443 隧道可供本机任意进程转发公网 443；内网与环回由 bogon 过滤拦截
- 仅 Windows，依赖 BoringSSL 本地编译
- 仓库不附基准数据，注释里的实测数字来自作者环境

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

代理与工作台只绑 `127.0.0.1`；再次启动会唤出已运行窗口。首启接管开关全关：程序会起代理，但不改系统设置；可在界面开启或手动把软件代理指到 `127.0.0.1:7810`。

## 开关

| 开关 | 默认 | 打开后写什么 | 怎么撤 |
| --- | --- | --- | --- |
| 分流接管 | 关 | WinINET 连接级 PAC + `AutoConfigURL` → 本地 `proxy.pac`；同时写 git 全局 `http.proxy`/`https.proxy` 与 6 个 GitHub 域的 `sslCAInfo` | 关开关或退出：只还原自己写的项 |
| MITM | 关 | `ca.crt` 装入**当前用户**受信任根 | 证书管理器删除 `GitPort Root`；`ca.key` 在 exe 目录 |
| 关窗到托盘 | 关 | 关窗口不退出 | 关掉即可 |
| 开机自启 | 关 | `HKCU\...\Run` 一项（`"exe路径" -tray`） | 关掉即删 |

`ca.key` 权限收紧到当前用户；收紧失败会删掉私钥并禁用 MITM。

## 配置

与 exe 同目录，键语法与手改须知见 [docs/CONFIG.md](docs/CONFIG.md)。

- `settings.json`：开关、镜像注册表（含用法模板）、压缩能力表、串发游标、还原备份。严格校验：类型或 JSON 错会报错并用默认设置运行，不写盘、不改原文件，改好重启恢复。
- `routes.json`：`ips`（IP、实测延迟、ECH 钥匙铺域名、服务域名）、`content` 名单（通配+括号排除）与 `intentTable`（拦截/下载/缓存/分片四键分诊表），可直接手改。content 内走竞速（每 IP 一腿并发，首胜即收），其余走串发（游标起步，失败作废重选，成功驻留）。
- 镜像在 `settings.json` 中配置，可按条停用；新增镜像显式写入前缀模板，特殊镜像可手改 `template`。

每 IP 恒 1 条 h2 连接，闲置 20 秒焚毁；均为写死常量。

## 镜像

首次安装内置 10 家（可按条停用）：

```
gh-proxy.org          gh-proxy.com          ghgo.de5.net
gh.meali.top          gh.dpik.top           ghproxy.icu
v4.gh-proxy.org       v6.gh-proxy.org       cdn.gh-proxy.org
axisnow.gh-proxy.org
```

- 只对不带 Range 的下载类 `GET`（codeload/objects/release-assets 等）生效；HEAD、API 与会话域不走镜像。
- 请求现造头：浏览器 UA，无 Cookie / Authorization / Referer。
- **校验只到结构**：200/206、非网页/JSON、无压缩头、206 起点为 0 且各流起点不漂移，**无内容哈希**。
- 后果：单家镜像只能污染自己负责的段；只有一家可用时等于单源替换。要核对请下载后比对官方 SHA256/GPG；不核就停用镜像。公共镜像会过期，运行期不自动淘汰，失效可在面板按条停用。

## 文件

```
ca.crt / ca.key    本地 CA
settings.json      开关、镜像与备份
routes.json        路由表与分诊表
.cache/            cache/（哈希命名资产缓存）、tmp 下载临时目录、crash.log
```

启动输出分段耗时（配置/路由表/CA/代理），仅 headless 回显 stdout；运行日志只在 WebUI 内存中查看，磁盘仅崩溃时写 `.cache/crash.log`。

## 测试

```
cargo test                    # 全量（联网测试默认 ignored）
cargo test pool::             # 只跑某模块
```

测试在 `src/tests/`，目录与被测模块一一镜像，测试导入走 `#[cfg(test)]` 不进 release；进程级全局态跨用例串行靠 `TEST_LOCK`。

## 构建

```
cargo build --release
cargo test
```

仅 Windows + BoringSSL 本地编译，换机器须核对 `.cargo/config.toml`：

- `[env]` 四个 `CC`/`CXX` 指向本机 clang-cl.exe（原生 cl.exe 会报 D8050/LNK1104）
- `INCLUDE`/`LIB` 指向 MSVC v143 与 Windows SDK
- `CMAKE_GENERATOR = "Ninja"`，`ninja.exe`/`nasm.exe` 在 PATH
- `[profile.dev.package.boring-sys]` 的 `opt-level = 1` + `debug = 0` 用于修 /MDd 链接错，勿删

缓存见 [docs/CACHE.md](docs/CACHE.md)，下载器见 [docs/DOWNLOAD.md](docs/DOWNLOAD.md)，术语见 [docs/GLOSSARY.md](docs/GLOSSARY.md)。