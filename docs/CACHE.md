# 缓存体系全解

当前架构：**数据请求一律回源，不做数据缓存**（浏览器会话内的内存缓存仍兜底同标签复用）；代理这层只做本地库存——**资产**（githubassets、viewscreen、主站 worker 三个独立容量域）。图片/媒体已不入库（旧图库退役，routes.json 里归分片直拉）；**首页快照缓存已移除**——GitHub 首页壳按版本换址（`/`、`/dashboard`、`/feed`），属"会变的数据"，见文末教训一。全部库存存在单个 SQLite 文件 `.cache/cache.db` 里（`blob` 与 `meta` 分表），放在 `server/mitm/cache/`：`cache_db.rs`（缓存库：读连接 + 单写线程 + 启动/退出/损坏恢复）、`mod.rs`（取与任务表）、`store.rs`（存）；分片拉取器在 `server/mitm/fetch.rs`，调用方向只有一条：总机 → 取 → 存 → 拉取器 → 通道池/上游。

---

## 0. 一句话总览

| 库 | 存什么 | 存在哪 | 保鲜期 | 拉法 |
| --- | --- | --- | --- | --- |
| 资产库 | githubassets 的 js/css/font（shelf `assets/githubassets`，上限 15MiB）、viewscreen 的 js/css/font（`assets/viewscreen`，上限 1.5MiB）、主站 worker 的 js/css/font（`assets/github`，`github.com/assets-cdn/worker/` 路径，上限 100KiB） | 同一个 `.cache/cache.db`，按 `meta.shelf` 各自独立统计与淘汰 | 永不过期（URL 即内容指纹），只超量淘汰 | 分片（githubassets、主站 worker）/ 整包直答（viewscreen：存自己取通道，自管停滞界） |

**不缓存**：所有数据响应（JSON、文本、通知、计数、搜索结果）一律回源；仓库页与首页等整页 HTML 零转换直出（首页壳在 `/`、`/dashboard`、`/feed` 间按版本换址，不做快照）；带查询串的变体、图片/媒体（归分片直拉，不入库）、未列入表内的资源、非 200 响应、资产类型门以外的响应（viewscreen 的非 js/css/font）。

---

## 1. 请求进来怎么走

总机（`switchboard.rs`）进门判一次即分流：

1. **遥测**（collector/alive/pixiv 广告/`_private/browser/`）本地吞掉，直接 204，不转发。
2. **下载转交**（release 下载路径、release-assets/objects/codeload）：交给独立下载器（忙碌或无可用镜像时回兜底页，8 秒自动刷新重试）。
3. **缓存门**：GET、不带 Range、不带 no-cache（Ctrl+F5 强刷绕过缓存）**且过行限定**（判定单点 `cache::gate_open` + 查 routes.json 的 intentTable 行：viewscreen 与 githubassets 行要资产后缀、worker 行按路径前缀——注定不缓存的请求直接去直连，不进缓存绕一圈）才交给 `cache::get`——查 URL 表（表内行先查库存命中，交回记 `store`），未命中按拉法叫存（githubassets 走分片任务、viewscreen 走整包直答任务）；图片/媒体在 routes.json 归分片（记 `shard`），只拉不存。
4. **直连腿**：缓存不管的走 get_direct（含风控页重试）。

---

## 2. 取/存/管三流程

- **取（mod.rs）**：表内行按 URL 查 `cache.db`（`meta JOIN blob`，经读连接）：命中先交缓存响应，并把 URL 记入内存 TOUCH 任务表（写线程批量刷 `meta.ts`，命中不直接写库、不改 BLOB）。
- **存（store.rs）**：未命中的行登记在途合并、起独立任务拉取入库（任务与浏览器连接解耦，跳转掐断不伤入库，**浏览器断开无所谓，任务总会自己拉完**）。资产类入库过类型门（js/css/font），**单条无大小上限**。入库发给写线程，在**同一个事务**内完成：upsert `blob`+`meta` → 刷入内存 TOUCH → 按 `meta.shelf` 统计 `SUM(size)`，超上限则按 `ts` 从最旧删到 `floor = cap - cap/8` 以下（`blob`/`meta` 同删）并记审计日志。资产永不过期（URL 即内容指纹，换内容即换 URL），唯一管理动作是超量淘汰。读取时遇到坏响应头按未命中处理，不删除坏行，后续正常入库覆盖恢复。
- **管**：没有独立清扫任务，没有入库节流清扫，也没有读路径删除；读取校验本身不写盘。时间戳唯一载体 = `cache.db` 的 `meta.ts`：命中与重新入库都刷新它，资产 LRU 看这一列。

---

## 3. 存储格式与目录

- **单文件库**：`.cache/cache.db`（SQLite，WAL 模式，`synchronous = NORMAL`，新库建表前设页大小 8192、两表 `WITHOUT ROWID`（url 单份存储），退出时 `wal_checkpoint(TRUNCATE)`）。
  - `blob(url PRIMARY KEY, headers BLOB, body BLOB) WITHOUT ROWID`：响应头 JSON + 正文；**刷新时间戳只改 meta，不重写 BLOB**。
  - `meta(url PRIMARY KEY, shelf, size, ts) WITHOUT ROWID` + 索引 `idx_meta_shelf_ts(shelf, ts)`：`size = headers 长度 + body 长度`，用于各 shelf 逻辑容量统计。
- **并发模型**：读走单条只读连接（`query_only=ON`，锁内串行；WAL 下读不阻塞写）；写、容量淘汰和 TOUCH 批量刷新全部进同一个写线程串行执行，入库与淘汰同事务。命中登记内存 TOUCH，写线程在最后一次命中安静 500ms 后（入库事务内则顺带）批量 `UPDATE meta SET ts`；进程强杀已提交事务不丢（WAL 恢复），掉电可能丢最近提交，缓存可重下故可接受。
- **容量是逻辑数据量**：15MiB / 1.5MiB / 100KiB 限制的是各 shelf 的 `SUM(meta.size)`，不是 `cache.db` 实际文件大小（页结构、索引、空闲页和 WAL 文件另计）。
- **损坏恢复**：打开失败或 `quick_check` 不过时，停写线程/弃读连接后把 `cache.db`、`cache.db-wal`、`cache.db-shm` 一起改名为 `cache.db.bad-<ts>*` 隔离，再重建空库；旧版散文件（`assets/`、`keep/`、`cache_index.json`）不读也不迁移，原样留在原处，删不删由用户自己决定。
- **键**：完整 URL 字符串（含查询串）。状态码恒 200 才入库（不落盘）。
- **单实例**：`.cache/cache.db.lock` 文件锁防止两个进程同时写同一个库。

---

## 4. 日志判读表

| 日志 | 含义 | 健康判读 |
| --- | --- | --- |
| `[缓存] 淘汰 shelf=... 前=..B 目标≤..B 删除=..个/..B 后=..B` | 某 shelf 逻辑容量超上限，同事务按最久未用淘汰到留 1/8 余量 | 发版日拉一波新资产时偶发，正常 |
| `[缓存] cache.db 完整性检查失败，准备重建空库` | 库损坏，`cache.db`/`-wal`/`-shm` 一起改名隔离后重建 | 非正常掉电/磁盘错误时出现，旧缓存丢弃可重下 |
| `[缓存] cache.db 被占用或无法加锁` | 另一个实例正持有 `.cache/cache.db.lock` | 多开实例时出现，本实例缓存停用 |
| `[库存] xxx 入库失败(原因)` | 资产入库被写线程拒绝（类型门/非缓存域） | 反复出现需看原因 |
| `200 OK (direct)` | 直连正常交付 | 成功态，不是"缓存没工作" |

---

## 5. 为什么是这个形状

**教训一（html 快照 + 全局底稿 + 增量解码）**：页面碎片被当快照写入 → 解码失败 → 自愈时连全局底稿一起删 → 底稿被碎片重建 → 所有存量解码错位 → 连环自毁。根因：把"会变的数据"存了下来。

**教训二（骨架胚 + 位置换装）**：不存数据了，改冻结资产引用、发版日换回旧引用——但内容哈希变了就意味着内容真的变了，旧 JS 配新 payload = 白屏。根因：JS 与数据是同代耦合的，冻结任何一代都会错配。

**教训三（首页快照撞上换址）**：首页快照按"唯一键 `https://github.com/`"随请求入库、后台核对 7 天保鲜——2026-12-28 起 GitHub 把首页壳拆成 `/`、`/dashboard`、`/feed` 三个按版本换址的网址，单键快照既盖不全也守不住（换账号串页、改版即陈旧）。根因还是教训一：首页壳是"会变的数据"，平台还在主动换它的地址。遂整体移除，不再适配。

**现在**：仓库页/首页 HTML 一个字节不改；数据请求一律回源，浏览器会话内的内存缓存负责同标签复用；磁盘里只有"URL 即内容指纹"的资产库存。缓存层里不再有需要跨版本对齐的东西，所以不再有能白屏的缓存。

---

## 6. 边界与已知限制

- 浏览器缓存命中时代理侧看不到请求，日志空是正常态，不要据此判断库存失效。
- Range 请求不进缓存门（库存只收完整 GET），直接走直连腿；分片拉取器是**拉取手段**（内部用 Range 分片并发拉整包），不接浏览器的 Range 请求。
- SSE（`text/event-stream`）不收：响应体不结束、事件流有游标语义，无法按"完整响应"缓存；WebSocket 长连接走转发，不进任何缓存层。
- GitHub 发版日：新哈希资产有一波一次性拉取——这是新 JS 配新数据的必要成本。
