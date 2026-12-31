# 配置文件格式（settings.json / routes.json）

两个文件都放 exe 同目录，可手改。启动时解析只到 JSON 层：文件不存在、JSON 语法错或字段类型/结构不匹配会直接报错并拒绝启动（界面弹窗，`-headless` 写 stderr），原文件不动，改好后再启动；值本身不合法（如 IP 写错、镜像地址写错）不拦截启动，留给使用方处理。顶层区块之间用空行隔开。代码出处：`src/settings/`（`mod.rs`、`sysproxy.rs`、`git.rs`、`autostart.rs`）、`src/robot/route_store.rs` 与 `src/robot/route.rs`。

**解析总则**：

- `settings.json`：按结构体反序列化四分区，任一分区 JSON 类型不匹配整份拒绝启动；不生成 `.bak`、不清洗、不捞字段，漏键取默认值；镜像地址等值不校验。
- `routes.json`：只校验根对象与字段类型（`ips`、`routes.content`、`intentTable`），类型不匹配整份拒绝启动；缺省分区取空，值不校验；不写盘、不备份、不改原文件；文件不存在同样拒绝。
- 两份文件中不认识的键一律忽略（不报错、不打日志）。

## routes.json —— 路由表与分诊表

组织形式为二部图：左边 IP 节点，右边路由键，边由节点 `hosts` 并集在运行时派生成路由行，行本身不落盘。

```json
{
  "ips": [
    {
      "ip": "140.82.114.6",
      "hosts": ["github.com", "codeload.github.com"],
      "latency": 187,
      "ech": "cloudflare-ech.com"
    }
  ],
  "routes": {
    "content": [
      "github.com",
      "*.githubusercontent.com(viewscreen,copilot-proxy)"
    ]
  },
  "intentTable": {
    "intercept": ["collector.github.com", "api.github.com/_private/browser/*"],
    "download": ["codeload.github.com", "github.com/*/releases/download/*"],
    "cache": ["github.com/", "github.githubassets.com/*.{asset}"],
    "shard": ["*.pximg.net/*", "*.{media}"]
  }
}
```

### `ips` —— 节点实测数据

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `ip` | 字符串 | 原样装载，不校验格式；拨号时由连接方处理无效地址 |
| `hosts` | 字符串数组 | 原样装载；派生路由行时跳过写法非法的键 |
| `latency` | 非负整数，可省 | 实测建连毫秒；0 表示未测且写盘不写；候选按它升序，测速与拨号回流更新 |
| `ech` | 字符串，可省 | 原样装载；缺省或 `null` 视为无；空值不写盘 |

### 路由键语法（`hosts` 与 `routes.content` 共用）

- 裸键 `github.com`：只认该域名本身。
- 通配键 `*.githubusercontent.com`：认全部子域。
- 括号排除 `*.githubusercontent.com(viewscreen,copilot-proxy)`：把列出的紧邻子域标签让给其他行或直连；排除项支持前导 `*` 后缀匹配（如 `*-asset`）。
- 每个 host 只命中一行，无最长键裁决；特殊子域需显式单列。

### `routes` —— content 名单

只认 `content` 一个键，是字符串数组，值原样装载。列中的域为**内容域**（竞速：全部候选一 IP 一腿并发，首胜即收），未列为**会话域**（串发，游标起步）。`routes` 非对象整表报错，其他键忽略。

### `intentTable` —— 总机分诊表

对象形式，键为去向、值为网址模式数组；读回与写回均按 intercept → download → cache → shard 顺序，只识别这四键，未知去向名忽略；值只验字符串数组类型，空数组或带空白原样装载。缺失即空表，全部请求直连。

匹配前一律剥掉查询串 `?` 及其后内容：

| 写法 | 含义 |
| --- | --- |
| `collector.github.com` | 纯域名：任意路径命中 |
| `github.com/` | 精确网址：剥掉查询串后恰好匹配（即仅首页） |
| `api.github.com/_private/browser/*` | 通配：`*` 匹配任意串 |
| `github.githubassets.com/*.{asset}` | 后缀字典：一条展开为多条（asset = js/mjs/css/woff/woff2/ttf/otf；media = png/jpg/jpeg/gif/webp/svg/mp4/webm/mov） |
| `*.{media}` | 通配后缀字典：任意域、路径以对应后缀结尾 |

### 手改须知

- 三段均可手改，重启生效；建议保持全小写、无多余空白、尾点或重复项。
- 值写错不阻止启动：坏路由键在派生路由行时跳过，坏 IP/坏 ECH 在命中拨号时失败。
- 文件读取或 JSON 类型解析失败会拒绝启动且不落盘；解析成功才写回测速结果与运行期延迟回流，排版保持（ip/hosts 分行、hosts 单行、0 不写、空名单/空分诊表不写键）。

## settings.json —— 开关、镜像、游标与备份

发布包提供 `settings.json` 模板，初始镜像、压缩记忆与界面初值只写在文件中，代码不内置默认镜像表，缺文件也不生成。启动时一次性整份装载。顶层分四区：`config`（开关/界面/镜像）、`state`（系统接管备份与 `githubPAC`）、`lastIp`（串发游标）、`encodingTable`（压缩记忆）。

```json
{
  "config": {
    "closeToTray": false,
    "mitm": false,
    "winRect": [0, 0, 0, 0],
    "downloadPath": "",
    "downloadDoneHideWindow": false,
    "downloadOpenPage": true,
    "workerMirrors": [
      { "url": "https://gh-proxy.org", "on": true, "template": "{mirror}/{url}" }
    ],
    "gitAccel": false,
    "lightTheme": false
  },

  "state": {
    "githubPAC": false,
    "proxyBackup": "",
    "gitProxyBackup": "",
    "lastPac": ""
  },

  "lastIp": { "github.com": "140.82.114.6" },

  "encodingTable": { "raw.githubusercontent.com": "br" }
}
```

| 分区 / 键 | 类型 / 缺省 | 作用 |
| --- | --- | --- |
| `config.closeToTray` | bool / false | 关窗不退出，缩回托盘 |
| `config.mitm` | bool / false | MITM 开关（需先装 CA） |
| `config.winRect` | [i32;4] / [0,0,0,0] | 主窗口位置与大小 |
| `config.downloadPath` | 字符串 / "" | 下载保存目录 |
| `config.downloadDoneHideWindow` | bool / false | 仅浏览器转交下载成功完成时缩回托盘 |
| `config.downloadOpenPage` | bool / 模板 true，缺键 false | 浏览器转交下载开始时弹窗并切下载页 |
| `config.workerMirrors` | 数组 / 模板预填，缺键空表 | 镜像注册表 |
| `config.gitAccel` | bool / false | git 加速开关（与 githubPAC 独立）：开=给 git 全局配置写 http.proxy/https.proxy 和 6 个 GitHub 域名的 sslCAInfo（原代理值备份在 state.gitProxyBackup，已有 sslCAInfo 不动），关=还原 |
| `config.lightTheme` | bool / false | 界面主题：false=暗色（默认），true=纸质白亮色；同时决定桌面窗口标题栏深浅与页面主题 |
| `state.githubPAC` | bool / false | 分流接管：把 WinINET 连接级自动配置脚本（PAC）指向本机 /proxy.pac，关闭时只还原本程序写的值（原值备份在 state.proxyBackup） |
| `state.proxyBackup` | 字符串 / "" | 系统代理原值备份（`http<1>https` 两段），还原后清空 |
| `state.gitProxyBackup` | 字符串 / "" | git 全局代理原值备份 |
| `state.lastPac` | 字符串 / "" | 最后写入的 PAC URL，用于识别归属 |
| `lastIp` | 对象（路由键→IP） | 串发游标；成功驻留、失败作废；按路由表全量键位规范输出，表外旧键丢弃 |
| `encodingTable` | 对象（域名→编码） | 压缩能力记忆：`br/zstd/gzip/deflate`（读到不认识的值按未知处理）；查不到视为未知，全发四档后观察记录（不覆盖手填） |

### `config.workerMirrors` 元素

| 字段 | 类型 / 缺省 | 说明 |
| --- | --- | --- |
| `url` | 字符串 | 镜像地址，读盘不校验，下载用到时按原值拼接；界面写入会 trim 去尾斜杠并去重 |
| `on` | bool / false，模板写 true | 是否进镜像链；缺键不视为启用 |
| `template` | 字符串 / "" | 用法模板：`{mirror}`/`{url}`/`{url_noscheme}`/`{url_enc}`；界面新增自动写 `{mirror}/{url}`，已有模板原样保留，特殊写法手改此字段；空值不兜底 |

数组元素必须是对象，纯字符串形态会使 `config` 分区类型报错。

### 手改须知

- 四分区启动时整份装载；文件缺失、JSON 语法错或字段类型不匹配直接拒绝启动，不写盘、原文件不动。
- 语义值（如坏镜像 URL）原样装载，用到时失败。
- 文件缺失或读取失败时不自动补模板。
- `downloadPath` 手填按原样使用；经界面写入会自动清洗。
- 改 `template` 须在程序未运行时改，运行中手改会被内存旧值回写覆盖。
- 系统接管相关 `state` 字段不建议手改，否则可能导致撤管清不掉或误清别家配置。
- 写盘为四分区全量固定键序原子输出，落盘后重新收紧文件 ACL 到当前用户。

## 分工

- **routes.json** 管“怎么连得快”：IP 节点、实测延迟、ECH、内容域名单、分诊表。
- **settings.json** 管“开什么、记住什么”：开关与镜像、接管备份、游标、压缩记忆。
- 两份文件都由发布包携带，启动时只做 JSON/类型解析：语法或类型写坏直接拒绝启动，不写盘、不改原文件；值写错不拦截，由使用方处理。