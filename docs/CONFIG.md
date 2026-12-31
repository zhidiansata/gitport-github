# 配置文件格式（settings.json / routes.json）

两个文件都放 exe 同目录，可手改。代码出处：`src/settings/`（`mod.rs`、`sysproxy.rs`、`autostart.rs`）、`src/robot/route_store.rs`、`src/robot/route.rs`。

## 启动校验规则

| 项 | 规则 |
|---|---|
| 文件缺失 / JSON 语法错 / 字段类型或结构不匹配 | 拒绝启动（界面弹窗；`-headless` 写 stderr），不写盘、不备份、不改原文件；改好再启动 |
| 不认识的键 | 忽略，不报错、不打日志 |
| 漏写的键 | 取默认值（空表 / false / 0 / ""） |
| 值不合法（坏 IP、坏镜像地址等） | 不拦启动，原样装载，留给使用方处理 |

`settings.json` 四个分区整份反序列化，任一类型不匹配即整份拒绝；不生成 `.bak`、不清洗、不补字段。`routes.json` 只校验根对象与 `ips`、`routes.content`、`intentTable` 的类型；缺省分区取空，值不校验。

## routes.json —— 路由表与分诊表

组织形式为二部图：左边 IP 节点，右边路由键；边由节点 `hosts` 并集在运行时派生成路由行，行本身不落盘。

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

| 分区 / 字段 | 类型 | 说明 |
|---|---|---|
| `ips[].ip` | 字符串 | 原样装载，不校验格式；拨号时由连接方处理无效地址 |
| `ips[].hosts` | 字符串数组 | 原样装载；派生路由行时跳过写法非法的键 |
| `ips[].latency` | 非负整数，可省 | 实测建连毫秒；0 表示未测，写盘时不写；候选按它升序，测速与拨号回流更新 |
| `ips[].ech` | 字符串，可省 | 原样装载；缺省或 `null` 视为无；空值不写盘 |

**路由键语法（`hosts` 与 `routes.content` 共用）**：

| 写法 | 含义 |
|---|---|
| `github.com` | 裸键：只认该域名本身 |
| `*.githubusercontent.com` | 通配：认全部子域 |
| `*.githubusercontent.com(viewscreen,copilot-proxy)` | 括号排除：列出的紧邻子域标签让给其他行或直连 |
| `*-asset` / `cdn-*` | 排除项支持前导 `*`（后缀匹配）或尾随 `*`（前缀匹配） |

每个 host 只命中一行，无最长键裁决；特殊子域需显式单列。

**`routes.content`**：只认 `content` 键，值为字符串数组，原样装载。列中的域为**内容域**（竞速：全部候选一 IP 一腿并发，首胜即收）；未列出的为**会话域**（串发，游标起步）。`routes` 非对象整表报错，其他键忽略。

**`intentTable`**：对象，键为去向、值为网址模式数组。读回与写回均按 intercept → download → cache → shard 顺序，只识别这四键，未知去向名忽略；值只验字符串数组类型，空数组或带空白原样装载。缺失即空表，全部请求直连。匹配前一律剥掉查询串 `?` 及其后内容：

| 写法 | 含义 |
|---|---|
| `collector.github.com` | 纯域名：任意路径命中 |
| `github.com/` | 精确网址：剥掉查询串后恰好匹配（仅首页） |
| `api.github.com/_private/browser/*` | 通配：`*` 匹配任意串 |
| `github.githubassets.com/*.{asset}` | 后缀字典：一条展开为多条（asset = js/mjs/css/woff/woff2/ttf/otf；media = png/jpg/jpeg/gif/webp/svg/mp4/webm/mov） |
| `*.{media}` | 通配后缀字典：任意域、路径以对应后缀结尾 |

**手改须知**：三段均可手改，重启生效；保持全小写、无多余空白、尾点或重复项。值写错不阻止启动：坏路由键派生时跳过，坏 IP / 坏 ECH 拨号时失败。解析成功才写回测速结果与延迟回流；排版保持 ip/hosts 分行、hosts 单行、0 不写、空名单/空分诊表不写键。

## settings.json —— 开关、镜像、游标与备份

发布包提供模板：初始镜像、压缩记忆与界面初值只写在文件里，代码不内置默认镜像表，缺文件也不生成。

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
    "lightTheme": false
  },

  "state": {
    "githubPAC": false,
    "proxyBackup": "",
    "lastPac": ""
  },

  "lastIp": { "github.com": "140.82.114.6" },

  "encodingTable": { "raw.githubusercontent.com": "br" }
}
```

| 分区 / 键 | 类型 / 缺省 | 作用 |
|---|---|---|
| `config.closeToTray` | bool / false | 关窗不退出，缩回托盘 |
| `config.mitm` | bool / false | MITM 开关（需先装 CA） |
| `config.winRect` | [i32;4] / [0,0,0,0] | 主窗口位置与大小 |
| `config.downloadPath` | 字符串 / "" | 下载保存目录 |
| `config.downloadDoneHideWindow` | bool / false | 仅浏览器转交下载成功完成时缩回托盘 |
| `config.downloadOpenPage` | bool / 缺省 false（模板写 true） | 浏览器转交下载开始时弹窗并切到下载页 |
| `config.workerMirrors` | 数组 / 模板预填，缺键空表 | 镜像注册表 |
| `config.lightTheme` | bool / false | false=暗色默认，true=亮色；同时决定标题栏深浅与页面主题 |
| `state.githubPAC` | bool / false | 分流接管：WinINET 连接级自动配置脚本指向本机 `/proxy.pac`；关闭时只还原本程序写入的值（原值备份在 `state.proxyBackup`） |
| `state.proxyBackup` | 字符串 / "" | 接管前用户原有的外家 AutoConfigURL 备份；还原后清空 |
| `state.lastPac` | 字符串 / "" | 最后写入的 PAC URL，用于识别自身残留 |
| `lastIp` | 对象（路由键→IP） | 串发游标；成功驻留、失败作废；按路由表全量键位规范输出，表外旧键丢弃 |
| `encodingTable` | 对象（域名→编码） | 压缩能力记忆：`br`/`zstd`/`gzip`/`deflate`；其余值（含旧版 `none`）按未知处理；未知时全发四档后观察记录（不覆盖手填） |

**`config.workerMirrors` 元素**：

| 字段 | 类型 / 缺省 | 说明 |
|---|---|---|
| `url` | 字符串 | 镜像地址；读盘不校验，下载用到时按原值拼接；界面写入会 trim 去尾斜杠并去重 |
| `on` | bool / false（模板写 true） | 是否进镜像链；缺键不视为启用 |
| `template` | 字符串 / "" | 用法模板：`{mirror}`/`{url}`/`{url_noscheme}`/`{url_enc}`；界面新增自动写 `{mirror}/{url}`，已有模板原样保留，特殊写法手改此字段；空值不兜底 |

数组元素必须是对象，纯字符串形态会使 `config` 分区类型报错。

**手改须知**：

- 四分区启动时整份装载；语义值（如坏镜像 URL）原样装载，用到时失败；文件缺失或读取失败不自动补模板。
- `downloadPath` 手填按原样使用；经界面写入会自动清洗。
- 改 `template` 须在程序未运行时改，运行中手改会被内存旧值回写覆盖。
- 系统接管相关 `state` 字段不建议手改，否则可能导致撤管失败或误清别家配置。
- 写盘为四分区全量固定键序原子输出，落盘后重新收紧文件 ACL 到当前用户。

## 分工

- `routes.json` 管“怎么连得快”：IP 节点、实测延迟、ECH、内容域名单、分诊表。
- `settings.json` 管“开什么、记住什么”：开关与镜像、接管备份、游标、压缩记忆。
