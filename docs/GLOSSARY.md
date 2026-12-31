# 术语速查

只收本项目自造的机制词；数字与当前代码常量对齐，以现行代码为准。

## 选路与通道

| 名词 | 大白话 |
| --- | --- |
| 二部图 | `routes.json` 的组织形式：左边 IP 节点、右边路由键，边表示该 IP 服务这些域名（现值随发布包维护） |
| 路由键 | `github.com` / `*.github.com` / 具体子域条目。裸键只认自身，`*.` 认子域；括号排除把子域让给其他行，每个 host 只命中一行 |
| host 分类 | `routes.json` content 名单内为**竞速**，其余为**串发**（会话域）；只影响建通道，与分诊表无关 |
| 通道 | 一条 IP 上的 h2 连接；每 IP 恒 1 条，靠 `:authority` 多路复用；流级与连接级窗口为 2^31−1 |
| 通道池 | 唯一取连接入口：按“使用说明”（host 名单含括号排除）匹配复用；风控重试按通道号精确摘除 |
| 建造锁 | 同 host 未命中只放一个拨号，其余等待；不设总时长上限，由单 IP 拨号超时封顶 |
| 闲置焚毁 | 通道空闲 20 秒（在途为零才计时）销毁，替代定时探活 |
| 遥测拦截 | GitHub 埋点（`/_private/browser/*`、alive、collector、ads.pixiv.net）本地回 204 |
| 拨号并发闸 | 同一时刻最多 48 个拨号在途 |
| 无 SNI 拨号 | 池内握手不发 SNI、不校验证书，MITM 下无目标字段可拦 |
| 握手分片 | 透传时 ClientHello 拆 2~3 段，首刀 1~16B、间隔 20~70ms 随机 |
| ECH 双信封 | 带 ECH 钥匙铺域名的节点走加密 ClientHello：真名锁内层；钥匙经 DoH(type65) 获取并缓存 30 分钟，内层被拒即作废重拉 |
| gh_defuse | 风控页化解：识别 403 restricted / 400 Whoa（解压前 4KB），作废游标、延迟沉底并摘通道换 IP，至多重试 24 次 |
| 测速 | 工作台按钮触发全部节点串发建连（TCP+TLS），建连耗时写回 `routes.json` 并清游标；ECH 节点跳过 |
| bogon 过滤 | 系统 DNS/DoH 结果过滤环回、私网、CGNAT、组播、保留段、6to4/Teredo 等非公网地址 |

## 浏览器侧加速（分片拉取器）

| 名词 | 大白话 |
| --- | --- |
| 分片拉取器 | 总机 Shard 分诊直接整包回出：128KB 初片探大小并作首段，剩余按 128KB 等分并发（无上限），h2 通道拉满，内存合并不落盘；任一段失败整单 502，不重试、不查库存、不写 no-store |
| 条件头透传 | 原样转发浏览器条件请求头（含 Referer），支持 304 原样返回 |
| 段停滞判装死 | 响应头 30s 不到或体 30s 无数据即判死，整单 502 |

## 内置下载器

| 名词 | 大白话 |
| --- | --- |
| 转交 | 总机把下载请求（GET 无 Range：`/releases/download/`、release-assets、objects.githubusercontent.com、codeload.github.com）交给下载器落盘；忙或无来源时回兜底页（8 秒刷新）；HEAD 与带 Range 不转交 |
| 单任务闸门 | 同时只跑一个下载；进行中再次启动直接拒绝，结束或 panic 由 Drop 守卫复位 |
| 来源 | 启用的镜像（`workerMirrors` 按模板展开，全部按表外域名拨号）+ 原地址（无条件加入，默认按表内域名拨号） |
| 探路片 | 各来源并发拨常驻 h2（最多 4 跳）发 `[0, 8KB)` 探路片：取总长、文件名并体检；非 200/206、网页/JSON、带压缩头拒收 |
| 胜者 | 206 分支首包先到者胜，败者流掐掉；赢家首包先落盘，起跑从其后继续 |
| 200 流式兜底 | 回 200 不认 Range 时胜者单源写到底并校验 `Content-Length`，截断不发布；其余来源退场 |
| 切片 | 总长定案后存活来源均分首包之后区间，各领一片跑 3s 出轨迹 |
| 来源机器人 | 每来源一个（`worker.rs`）：经机器人拨常驻 h2（表外镜像走系统 DNS，原地址按表内域名拨；都不进公共池）、探路体检、管理流控制块 |
| ECT | 起跑 3s 按回归斜率选源：记录 `(时刻, 累计字节)`，未下完补水平点，已完成不补；斜率即速度，预计耗时=剩余÷斜率；R² 只诊断；无时间轴不参选 |
| 换源 | 主力 2s 内进展不足 1MB 时从磁盘缺口重推，ECT 次小未试来源顶上；不重复试，死流也走此机制自愈 |
| 常驻通道 | 每来源一条常驻 h2，流复用连接；地址与连接绑定，跟跳即换连接；`close()` 物理掐断 |
| 覆盖表 | 分片按绝对位置直接写（循环 `seek_write` 写全才记账，幂等）+ 升序区间表记已落盘字节；盖满即完成，有位图随机对拍 |
| 文件名 | 优先 `Content-Disposition` 文件名，否则取 URL 末段；同名加 ` (n)` 后缀，不静默覆盖 |
| 下载看门狗 | 200ms 一拍，落盘 60 秒零进展或全部来源试尽即失败 |
| 身份头剥除 | 对镜像请求现造头（浏览器 UA、identity，无 Cookie/Authorization/Referer） |

## 缓存

| 名词 | 大白话 |
| --- | --- |
| 缓存门 | 总机进门判一次：GET、无 Range、无 no-cache 且 `intentTable` 命中 `cache` 才进缓存层；总机不再强制 `no-store` |
| 哈希文件 | `.cache/cache/<URL SHA-256>`：一资产一文件，格式为 4 字节头长度 + 响应头 JSON + 正文；空目录跳过哈希计算 |
| 交付监测 | 响应体被连接层完整取走算成功，提前断开或丢弃算失败 |
| 落盘规则 | 未命中拉取后浏览器完整收到不写盘；浏览器已关则拉完，合法资产（200 + js/css/font）写哈希文件 |
| 删除规则 | 命中并完整交付后删除；中途失败保留 |
| 通用分片 | `intentTable` 的 shard 行由总机直调分片拉取器整包回出，不查库存不落盘；仅 GET 无 Range，带 Range 落直连；不写 no-store |
| 坏缓存文件 | 解析失败按未命中并删除 |

## 诊断

| 名词 | 大白话 |
| --- | --- |
| 诊断头 | 响应带 `x-gitport-route`：`store/direct/download/shard/stream/telemetry`；`x-gitport-upstream` 为实际命中 IP |
| 压缩能力表 | `settings.json` 的 `encodingTable`：域名→br/zstd/gzip/deflate/none；未知时全发四档并观察响应记录（去重、不覆盖手填）；后续按标记与客户端能力取交集；分片全程用初片编码 |

## 边界数字

| 场景 | 数值 | 代码在哪 |
| --- | --- | --- |
| 代理 / 工作台端口 | 7810 / 7811 | base.rs |
| 收不齐完整请求头 | 30s 断开 | base.rs |
| 候选 IP TCP / TLS 限时 | 1.5s / 1.5s，超时换下一个 | base.rs |
| h2 SETTINGS 等待 | 最多 5s，否则连接作废 | base.rs |
| h2 通道空闲 | 20s 销毁 | base.rs |
| 透传隧道首字节 / 总寿命 | 8s 断开 / 最长 1 小时 | base.rs |
| 同时服务连接数 | 最多 256 | base.rs |
| 在途拨号数 | 最多 48 | base.rs |
| 透传握手分片 | 首段 1~16B，间隔 20~70ms 随机 | base.rs |
| 内存日志环 | 2000 条 | base.rs |
| 等待同 host 建造锁 | 不设额外上限，由单 IP 拨号超时封顶 | pool.rs |
| 竞速硬窗 | 8s | robot/mod.rs |
| 下载器调度/进度拍频 | 200ms | download/mod.rs |
| 探路片 Range | 0-8191（8KB） | download/worker.rs |
| 起跑认准 | 3s 按 ECT 认准 | download/mod.rs |
| 换源门槛 | 2s 内进展不足 1MB | download/mod.rs |
| 胜出片保留 / 交付份数 | 2MB / 32 份 | download/mod.rs |
| 探路阶段总预算 | 30s | download/mod.rs |
| 通道帧预算 | 响应头 2s、单帧 6s、探路首帧 12s | download/channel.rs、worker.rs |
| 200 流式单帧 | 30s | download/mod.rs |
| 下载看门狗 | 60s 零进展失败 | download/mod.rs |
| 分片拉取器段粒度 | 128KB，无上限 | server/mitm/fetch.rs |
| 分片拉取器停滞 | 头 30s / 体 30s，任一段失败 502 | server/mitm/fetch.rs |
| 缓存哈希键 | URL（含查询串）SHA-256；空目录跳过 | server/mitm/cache.rs |
| 缓存落盘条件 | 浏览器未完整收到且 200 + js/css/font | server/mitm/cache.rs |
| 缓存删除条件 | 命中并完整交付后删除；无容量淘汰 | server/mitm/cache.rs |
| MITM 请求体缓冲 | 上限 1MB，超限转流式 | server/mitm/mod.rs |
| MITM 客户端握手 / 风控重试 | 15s / 最多 24 次 | server/mitm/mod.rs、defuse.rs |
| MITM 叶子证书缓存 | 512 张，365 天有效、358 天重签 | certgen.rs |
| ECH 钥匙缓存 | 30 分钟，内层被拒即作废 | robot/resolve.rs |
| DoH 预算 | 系统 DNS 5s；DoH 查询/收体各 2.5s | robot/resolve.rs |