# 配置文件格式（settings.json / routes.json）

两个文件都放 exe 同目录，可手改，解析一律严格校验：写坏会报错并指出位置，本次以空路由表/空分区运行，原文件不动、不写盘，改好重启恢复。顶层区块之间用空行隔开。代码出处：`src/settings.rs`、`src/robot/route_store.rs` 与 `src/robot/route.rs`。

**校验总则**：

- `settings.json`：严格按 schema 校验 JSON 与字段类型，镜像逐条校验；四分区独立反序列化，坏分区只清空自身并记日志，其余照常；不生成 `.bak`、不清洗、不捞字段，漏键取默认值。
- `routes.json`：整份严格校验（根对象、`ips` 非空数组、节点字段、`routes.content`、`intentTable`），任一处不合规整份拒绝并报错位置（如 `ips[3] hosts[1]`）；本次空表直连、不写盘、不备份、不改原文件。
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
| `ip` | 字符串 | 规范点分 IPv4（0~255，无空白）；范围段、CIDR、越界整表拒绝 |
| `hosts` | 字符串数组 | 该 IP 服务的路由键；非空、无空白、全小写、无尾点、不重复，否则整表拒绝 |
| `latency` | 非负整数，可省 | 实测建连毫秒；0 表示未测且写盘不写；候选按它升序，测速与拨号回流更新 |
| `ech` | 字符串，可省 | ECH 钥匙铺域名；有值须非空、无空白、全小写、无尾点，不接受 `null`；空值不写盘 |

### 路由键语法（`hosts` 与 `routes.content` 共用）

- 裸键 `github.com`：只认该域名本身。
- 通配键 `*.githubusercontent.com`：认全部子域。
- 括号排除 `*.githubusercontent.com(viewscreen,copilot-proxy)`：把列出的紧邻子域标签让给其他行或直连；排除项支持前导 `*` 后缀匹配（如 `*-asset`）。
- 每个 host 只命中一行，无最长键裁决；特殊子域需显式单列。

### `routes` —— content 名单

只认 `content` 一个键，是字符串数组合法项规则同 `hosts`。列中的域为**内容域**（竞速：全部候选一 IP 一腿并发，首胜即收），未列为**会话域**（串发，游标起步）。`routes` 非对象整表报错，其他键忽略。

### `intentTable` —— 总机分诊表

对象形式，键为去向、值为网址模式数组；读回与写回均按 intercept → download → cache → shard 顺序。仅允许这四键，值须为非空字符串数组且模式无首尾空白；非法键、空数组、非字符串、带空白均整表报错。缺失即空表，全部请求直连。

匹配前一律剥掉查询串 `?` 及其后内容：

| 写法 | 含义 |
| --- | --- |
| `collector.github.com` | 纯域名：任意路径命中 |
| `github.com/` | 精确网址：剥掉查询串后恰好匹配（即仅首页） |
| `api.github.com/_private/browser/*` | 通配：`*` 匹配任意串 |
| `github.githubassets.com/*.{asset}` | 后缀字典：一条展开为多条（asset = js/mjs/css/woff/woff2/ttf/otf；media = png/jpg/jpeg/gif/webp/svg/mp4/webm/mov） |
| `*.{media}` | 通配后缀字典：任意域、路径以对应后缀结尾 |

### 手改须知

- 三段均可手改，重启生效；写法须全小写、无多余空白、尾点或重复项。
- 任一处不合规都会记录位置与原因，本次空表直连，不修改原文件、不备份，修正后重启恢复。
- 仅文件合法时写回测速结果与运行期延迟回流，排版保持（ip/hosts 分行、hosts 单行、0 不写、空名单/空分诊表不写键）；装载无效时拒绝落盘。

## settings.json —— 开关、镜像、游标与备份

发布包提供 `settings.json` 模板，初始镜像、压缩记忆与界面初值只写在文件中，代码不内置默认镜像表，缺文件也不生成。顶层分四区：`config`（开关/界面/镜像）、`state`（系统接管备份与 `githubPAC`）、`lastIp`（串发游标）、`encodingTable`（压缩记忆），按需惰性加载。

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
    ]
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
| `state.githubPAC` | bool / false | 分流接管：写 WinINET PAC + git 代理与 6 域 `sslCAInfo` |
| `state.proxyBackup` | 字符串 / "" | 系统代理原值备份（`http<1>https` 两段），还原后清空 |
| `state.gitProxyBackup` | 字符串 / "" | git 全局代理原值备份 |
| `state.lastPac` | 字符串 / "" | 最后写入的 PAC URL，用于识别归属 |
| `lastIp` | 对象（路由键→IP） | 串发游标；成功驻留、失败作废；按路由表全量键位规范输出，表外旧键丢弃 |
| `encodingTable` | 对象（域名→编码） | 压缩能力记忆：`br/zstd/gzip/deflate/none`；查不到视为未知，全发四档后观察记录（不覆盖手填） |

### `config.workerMirrors` 元素

| 字段 | 类型 / 缺省 | 说明 |
| --- | --- | --- |
| `url` | 字符串 | 镜像地址，须 `https://` 开头、无空白、无尾斜杠（界面写入会 trim 去尾斜杠并去重） |
| `on` | bool / false，模板写 true | 是否进镜像链；缺键不视为启用 |
| `template` | 字符串 / "" | 用法模板：`{mirror}`/`{url}`/`{url_noscheme}`/`{url_enc}`；界面新增自动写 `{mirror}/{url}`，已有模板原样保留，特殊写法手改此字段；空值不兜底 |

数组元素必须是对象，纯字符串形态会使 `config` 分区校验失败。

### 手改须知

- 四分区可手改；JSON 不合法或根非对象时按空配置运行并记日志。
- 按需解析分区：坏分区只清空自身；`config` 整块校验，`workerMirrors` 任一不合规则整个 `config` 按空处理。
- 文件缺失或读取失败时不自动补模板，按空配置运行并留痕。
- `downloadPath` 手填按原样使用；经界面写入会自动清洗。
- 改 `template` 须在程序未运行时改，运行中手改会被内存旧值回写覆盖。
- 系统接管相关 `state` 字段不建议手改，否则可能导致撤管清不掉或误清别家配置。
- 写盘为四分区全量固定键序原子输出，落盘后重新收紧文件 ACL 到当前用户。

## 分工

- **routes.json** 管“怎么连得快”：IP 节点、实测延迟、ECH、内容域名单、分诊表。
- **settings.json** 管“开什么、记住什么”：开关与镜像、接管备份、游标、压缩记忆。
- 两份文件都由发布包携带并严格校验：写坏即报错并降级运行（空路由表直连 / 空配置），不写盘、不改原文件，改好重启恢复。