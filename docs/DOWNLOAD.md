# 下载器全解（Go 版独立 CLI）

下载器已不是主程序里的 Rust 模块，而是与主程序成对部署的独立 CLI：`go_downloader.exe`（源码在 `go_downloader/`）。主程序只负责**认出下载请求并转交**，以及给 WebUI 提供一行总进度；真正的拨号、TLS、分片、调度、落盘全在 CLI 里。

**职责边界**：主程序不拼 URL、不读下载配置、不碰镜像；CLI 自己拼 URL、读 `settings.json`、用 Go 标准 TLS + ALPN h2 直连镜像域名，并按非参数经验分布调度多来源分片。主程序侧相关代码：`src/server/mitm/switchboard.rs`（分诊 `Route::CliHandoff`）、`src/server/mod.rs`（`launch_go_downloader`）、`src/webui.rs`（下载页与内存进度接口）。

## 目录结构

```
go_downloader/
├── main.go                  入口：参数、信号、装配、总进度上报
├── settings.go              读 settings.json（镜像表 / 加速片数 / 默认目录）
└── internal/
    ├── cache/               绝对位置落盘与覆盖表（store.go / coverage.go）
    ├── transport/           Go TLS+h2 拨号与协议解析（conn.go / http.go）
    ├── status/              状态汇总、plain/json 输出、内存进度上报（agg.go / output.go / report.go）
    └── engine/              编排、机器人、通道、轨迹预测（engine.go / scheduler.go / worker.go / channel.go / trace.go）
```

依赖单向：`engine` → `cache` / `transport` / `status`，`main` → 全部，叶子包互不依赖。

---

## 0. 一句话总览

| 阶段 | 做什么 | 谁在做 |
| --- | --- | --- |
| 转交 | 主程序认出 `Intent::Download`，把原始 `(host, path_and_query)` 递给 CLI，回 `204 No Content (cli-handoff)` | 主程序 `switchboard` |
| 拼 URL | CLI 自己拼 `https://{host}{pq}`；手输模式则直接用输入 URL | CLI `main.go` |
| 探路 | 全部镜像来源并发发一个 512KB 探路片，探总长 / 文件名 / 是否认 Range | 来源机器人（第 0 通道） |
| 起跑 | 总长定案即按存活来源数均分，每来源直领一片跑 3s | 主流程 `startRun` |
| 认准 | 起跑 3s 按经验分布 ECT 认准最小的那个镜像，掐掉其余所有流 | `pickSource` + `msgKill` |
| 交付 | 胜出片留 2MB 剩余、多的切下；其余按磁盘缺口均分 32 份交给认定镜像；2s 内不足 1MB 进展则由 ECT 次小顶上 | `commit` |
| 后续 | 不再派发 / 不重派 / 不切尾 / 不对账 | — |
| 收尾 | 覆盖表盖满 → 刷盘 → 改名到保存目录 | 主流程 `cache.TheStore.Finish` |

---

## 1. 进来怎么走

**两个入口，最终都拉起同目录的 `go_downloader.exe`**（`launch_go_downloader`，找不到就明确报错）：

1. **浏览器下载**：`Intent::Download` 且 GET、无 `Range` 头 → `Route::CliHandoff` → `go_downloader.exe --proxy-request <host> <path_and_query>`，浏览器侧回 `204`（`x-gitport-route: cli-handoff`）。主程序只递原始 host 与路径，不拼 `https://`、不读 `downloadPath`。
2. **下载页手输 URL**：`POST /api/download` 校验 `http(s)://` 后直接 `go_downloader.exe <URL>`。

拉起时统一附 `--status-url http://127.0.0.1:<webui端口>/api/download/status`。`settings.json` 的 `downloadPopup` 决定窗口形态：默认 `false` → 加 `CREATE_NO_WINDOW` 纯后台跑；打开则弹 cmd 窗口看滚动日志。

**CLI 参数**：`go_downloader <URL> [--out 目录] [--settings 路径] [--ui plain|json] [--proxy-request <host> <path_and_query>] [--status-url 地址]`。`--ui auto|tui` 一律退化为 `plain`；`--out` 缺省读 `settings.json` 的 `downloadPath`，再空则用当前目录。退出码：`0` 成功、`1` 失败、`130` 取消（Ctrl+C）。

**来源收集**（`collectSources`，纯镜像）：只读 `settings.json` 的 `workerMirrors`（`on` 缺省视为开、且未标 `invalid`）；**没有直连来源**，没有可用镜像时直接报错退出。镜像 URL 拼装由 `sourceKind.initialURL`：有 `template` 就展开 `{mirror}` / `{url}` / `{url_noscheme}` / `{url_enc}`，无模板则 `prefix + "/" + origURL`。

**零磁盘输出**：明细事件只进内存环形缓冲（300 条）并输出到 stdout（后台隐藏窗口时由系统丢弃）；总进度每 250ms POST 给主程序 `POST /api/download/status` 存进程内存，WebUI `GET /api/download` 读回显示，终态超过 15s 归空闲。CLI 不写任何 `godl.log` / `godl_status.json`；唯一临时落盘是 `exe 同目录/.cache/tmp/` 下的下载临时文件，任务退出即删。

---

## 2. 探路与切片

探路片 = `[0, 512KB)`（`ProbeLen`），发往全部来源的第 0 通道并行开跑。请求带浏览器 UA、`Accept-Encoding: identity`、`Range: bytes=0-524287`。

- **206（认 Range）**：总长取 `Content-Range` 的 `/总长`，文件名取 `Content-Disposition`，起跑按存活来源数均分、每来源直领一片跑 3s 出实测轨迹；落盘按绝对位置写、覆盖表合并去重。
  - **206 带 `Content-Encoding` 直接拒收**：Range 落在压缩字节上（实测 `Content-Range` 总长是压缩后尺寸），各片解码后拼不回原文，直接下架该来源。
- **200（不认 Range）**：CAS 抢流式名额，胜者切 `streamToFile` 单源顺序写到底，其余探路流自毁。这是最脆的一条路径：胜者中途断流没有备胎可换。
- **codeload 与 release 的实测差异**：`codeload.github.com/zip/...`、`github.com/.../archive/...` 这类打包链接经公益镜像通常回 200（不支持 Range）；`github.com/owner/repo/releases/download/...` 的 release 附件，多数镜像回 206 带 `Content-Range`，能真正跑多来源分片并发。

---

## 3. 四层结构

| 层 | 代码位置 | 职责 |
| --- | --- | --- |
| 主流程（起跑 / 认准 / 交付 / 收尾） | `engine.go` `mainLoop` | 起跑、3s 认准、均分 32 片交付、收尾判定；200ms 一拍 + 敲钟即醒 |
| 来源机器人（每镜像一个） | `worker.go` `robot.runLoop` | 只建**一条**常驻 h2 通道子任务，收指令在该通道上开新流，流退出只摘流 |
| 通道子任务（每来源一条） | `channel.go` `channelTask` | 拨一条常驻 h2、报就绪（DialOK），之后开放复用函数：每收到一个流任务就地起一个流子任务，自己不退场 |
| 流子任务（每个 Range 一个） | `channel.go` `streamTask` | 发 Range、跟跳、探路/206 校验、逐帧写盘、记独立 `*trace`、汇报终态 |

机器人状态自持，被问才给 `RobotReport`（含每条流的 `*trace` 指针与通道就绪标志）；主流程从不直接读共享的来源状态。每条流从出生起挂一条终身连续的 `*trace`，调度全落在流上，中间没有 `Speed` / `OwnRate` 账本。

---

## 4. 起跑 3s 认准：非参数经验分布 ECT

待派队列有片就问一圈机器人（200ms 一拍 + 敲钟即醒），每条通道用 `trace.projectMS(need, now)` 竞标**预计完成时间**。

**轨迹模型（`trace.go`）**：每收到一帧记一个 `(时刻, 通道累计字节)` 点，保留最近 8s / 256 点（跨片不归零）。预测不拟合直线/抛物线、不算速度，直接把每个历史点当起跑线做双指针扫描：

- `projectMS(need)`：对每个起点求「历史上真实推进 `need` 字节花了多久」，起点到末帧不足 `need` 的按自己那段真实历史比例外推；按终点距今做 1.2s 半衰期加权取 **P75** 保守耗时，再加当前静默相位。
- `capacityIn(windowMS)`：同样每个起点扫「真实 `windowMS` 内推进多少字节」，加权取 **P35** 保守下界；先扣掉当前静默相位再算。
- `shape(now)`：对比「按起点新近度加权（400ms 半衰期）」与「全窗口等权」完成基准字节的经验耗时中位数，判 `shapeRamp` / `shapeSteady` / `shapeDecay`；帧数 <4 或跨度 <250ms 判 `shapeCold`，末帧距今 >1.5s 判 `shapeFlat` 且不可投影。
- 全点参与：改动中间任意一帧都会改变多个起点的观测值，`trace_test.go` 有硬断言钉这条。

**认准规则**（`sourceECT` / `pickSource`）：

- 现有流：空闲 `projectMS(piece) + T2`；忙碌 `projectMS(InFlight + piece) + T2`；在途流停滞或静默超 P90 预算跳过，空闲流静默是正常等活（给中性兜底）。
- 新开流（`newStreamECT`）：通道已就绪才允许；借用同源在途流中最优的 `projectMS(piece)`，无 T1（通道已在），加 `T2 + 流数*200ms` 惩罚；同源在途流卡死时禁开新流。
- **认准**：起跑 3s 时对就绪来源取各自最优轨迹的 `projectMS(piece)` + `T2ms`，选 ECT 最小的唯一镜像，掐掉其余所有流；胜出镜像负责的那片保证留 2MB 剩余、多的切下来。日志 `[下载器] 起跑 3s 认准 … (ECT 最小), 留 …B, 其余 …B 按 32 份均分得 … 段`。

---

## 5. 落盘：绝对位置 + 覆盖表

`cache/store.go` 的核心决定：**每帧按它在文件里的绝对位置直接写**（`WriteAt`），另记一张覆盖表（`coverage.go`，升序、互不相接的区间表，吸收相邻重叠段）。

- **为什么**：按"片起点追加"则每个字节区间任何时刻只能有一个主人，切尾必须分毫不差；按绝对位置写是**幂等**的——同一段下重了、切多了，写进去的还是同样的字节。
- **断点**：`CoveredRunEnd(start)` = 从起点起连续盖到的位置，片重派时自动跳过已落盘部分；`WriteAt` 只把新覆盖的字节计入 `status.DoneBytes`。
- **不重派**：认准交付后没有派发器、加速器、切尾与回队；失败流的区间不再补派。
- **收尾**：覆盖表必须盖满且形状恰为一段 `[0,total)`（`Finish` 拒绝异常形状）→ `Sync` → 关句柄 → `Publish`（同卷改名，跨卷先拷到 `.staging` 再改名）到保存目录。
- **文件名**：`Content-Disposition` 的 filename 优先，没有才退 URL 末段（`transport.FileNameOf`，空名兜底 `download.bin`）；同名自动加 ` (n)` 后缀，最多 999 个，绝不静默覆盖。

---

## 6. 均分交付：q=⌊S/32⌋、r=S-32q

起跑 3s 认准 ECT 最小的镜像、掐掉其余所有流、胜出片留 2MB 剩余后，主流程直接从磁盘已落盘字节推出缺口（`Gaps()`），扣掉胜出片保留段，取剩余缺口总长 `S` 按 `q=⌊S/32⌋`、`r=S-32q` 切成 32 份（r 份 `q+1`、32-r 份 `q`），顺序铺回实际缺口区间，交给认定镜像的常驻 h2 通道并发跑。

当前镜像 2s 内进展不足 1MB 即视为失败：从未试过的来源里按当前 ECT 取次小，**从头顶上不成立**——仍从磁盘已落盘字节推出未下区间，按同一公式均分后交给它；已试过的来源不再重复顶上。

- **健康慢流**：先找全场最快流的 `projectMS(InFlight)` 作基准；某流预计剩余 > `cutOverMS=2000ms` 且比最快晚超 2s，就按 `capacityIn(keepMS=900ms)` 算出未来 0.9s 能保守消化的字节数，把尾巴水平截断（切出量不足 `cutMinMS=1100ms` 的一半则不动）。
- **只切这一刀**：无派发、无切尾、无自保、无回队；流失败只摘流，缺口不补。
- **P90 熔断只用于调度侧**：传输层 `frameStall = 6s` 硬火警不变，避免误杀正常等回源间隙。

日志：`[下载器] 起跑 3s 认准 … (ECT 最小), 留 …B, 其余 …B 按 32 份均分得 … 段`。

---

## 7. 失败、跳转与取消

- **帧预算**：探路等首帧 12s（`probeFrameBudget`）、探路响应头 30s（`probeHeadBudget`）、普通请求头 2s（`headBudgetConst`）、首帧爬坡 1.5s（`ttfbBudget`）、传输期单帧硬火警 6s（`frameStall`）、流式读单帧兜底 30s（`frameBudget`）。静默超预算 = 警报 + 摘流。
- **跳转**：片级 301/302/307 跟跳，新址写回通道供下片复用，`MAX_HOPS=6` 防环。
- **退场分级**：通道拨号失败 = 整来源下架；单条流失败只摘这条流，通道和其余流照常（`aliveWorkers -1`、面板移除只在整来源退场时发生）。
- **无进展**：主循环 200ms 一拍，落盘 60s 零进展判失败；全部来源退出也判失败。
- **取消**：Ctrl+C 置取消标志，清理临时目录，退出码 130。浏览器转交失败直接回代理错误页，不静默改道。

---

## 8. 面板与日志判读表

下载页（`#view-download`）提供：URL 输入、保存目录输入 +「选择 / 打开 / 保存目录」按钮、「开始下载」、「显示 cmd 日志窗口」开关（`downloadPopup`）、「下载完成后自动缩回托盘」开关（仅浏览器转交完成触发）、以及**一行总进度**（进度条 / 百分比 / 已下 / 总长 / 速度 / 阶段，来自 `GET /api/download` 读进程内存）。没有来源与通道明细面板；需要看逐帧事件就打开 cmd 窗口。

| 日志 | 含义 | 健康判读 |
| --- | --- | --- |
| `[下载转交] 已交给 go_downloader: …` | 浏览器请求已转交，回 `204 cli-handoff` | 正常 |
| `[下载器] 任务开始: … (N 镜像来源)` | CLI 起飞，纯镜像模式 | 正常；0 来源会直接报错 |
| `[建连] {源} ✅h2` | Go TLS + ALPN h2 握手成功 | 正常 |
| `[探路] … 首字节胜出, 其余探路流自毁` | 探路胜者产生 | 正常 |
| `[探路] … 不支持 Range (200), 切换流式单源下载` | 该 URL 经镜像不认 Range，走单源 | 独跑无备胎；release 附件通常不会这样 |
| `[下载器] 总 {N}B, k 来源各领一片起跑 3s` | 起跑开始 | 正常 |
| `[下载器] 起跑 3s 认准 {host} (ECT 最小), 留 {K}B, 其余 {N}B 按 32 份均分得 {M} 段` | 掐其余流、胜出片留 2MB、按磁盘缺口一次性交付 | 正常；只出现一次 |
| `[警报] 通道#N 轨迹#N 静默超预算` | 单流卡死，只摘这条流 | 偶发正常 |
| `[收尾] 完成: {路径} ({N}B)` | 覆盖表盖满、发布成功 | ✅ |
| `❌ 没有可用镜像来源` / `找不到 go_downloader.exe` | 配置缺失或没成对部署 | 检查 `settings.json` 与 exe 同目录 |

---

## 9. 边界与已知限制

- **单任务**：CLI 进程是一次性任务，同一时刻一个下载；主程序不排队，第二个请求直接拉起新进程（各自独立临时目录，目标文件同名自动加 `(n)`）。
- **纯镜像、无直连**：只从 `settings.json` 的 `workerMirrors` 取源；没有可用镜像直接失败退出，不回退直连。
- **URL 类型决定能否分片**：release 附件多数镜像回 206，可多来源分片并发；codeload / archive 打包链接多数镜像回 200，只能流式单源，断流没有备胎。
- **零磁盘日志/状态**：明细只在内存与 stdout，总进度只在主程序内存，重启即清空。
- **浏览器断开无所谓**：转交后任务与浏览器连接解耦，浏览器关页照常拉完发布到保存目录。
- **断点只认本次**：取消/失败即清临时文件夹，不做跨进程断点续传；段内续传（片重派跳过已落盘字节）是覆盖表天然能力。
- **镜像无内容校验**：信任镜像回的字节，不校验哈希；单家镜像只能污染自己负责的那段。
- **仅 https / 下载分诊门**：主程序只对 `Intent::Download` 且 GET、无 `Range` 头的请求转交；带 `Range` 的浏览器请求（如视频拖动）走直连，不进 CLI。
