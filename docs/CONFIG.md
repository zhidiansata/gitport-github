# 配置文件格式（settings.json / routes.json）

两个文件都放 exe 同目录，都可以手改，解析一律**严格校验**：写坏就报错并写明哪一处什么错，本次以空路由表/默认设置运行，原文件一个字节不动、不写盘，改好重启即恢复。字段与解析逻辑的代码出处：settings 在 `src/settings.rs`，routes 在 `src/robot/route_store.rs` 与 `src/robot/route.rs`。

**校验总则**：

- `settings.json`：JSON 语法与字段类型严格按 schema 校验，镜像地址逐条校验；任何一处不合法整份拒绝，日志写明具体字段与原因。本次用默认设置运行并拒绝任何写盘，也不去动系统代理和 git；不生成 `.bak`、不自动清洗、不从坏文件里捞字段。漏键取默认值。
- `routes.json`：整份严格校验（根对象、`ips` 非空数组、每个节点的 IP/hosts/ech、`routes.content`、`intentTable`）；任何一处不合规整份拒绝，报错带位置（如 `ips[3] hosts[1]`）。本次空表直连，不写盘（含测速落盘）、不生成 `.bak`、不自动清洗或改写原文件。
- 两份文件里**不认识的键一律忽略**（如 `routes` 里 `content` 以外的键、节点里多余字段、顶层多余键），不报错也不打日志。

---

## routes.json —— 路由表（哪个 IP 服务哪些域名 + 分诊表）

组织形式是**二部图**：左边一批 IP 节点、右边一批路由键（域名），边 = "这个 IP 服务这些域名"。边的落盘载体就是每个 IP 节点自带的 `hosts` 清单——运行时把它们的并集派生成路由行，**行本身不落盘**。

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

### `ips` 块 —— 节点实测数据（每条一个 IP）

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `ip` | 字符串 | **规范单个点分 IPv4**（每段 0~255，无首尾空白）；范围段、CIDR、越界一律整表拒绝 |
| `hosts` | 字符串数组 | 该 IP 服务的路由键（语法见下）；必须非空数组，每项非空、无任何空白、全小写、不带尾部 `.`、不重复，否则整表拒绝 |
| `latency` | 非负整数，可省 | 实测建连毫秒；**0 = 未测，写盘时 0 不写**；候选按它升序，未测垫底。测速按钮与每次拨号都会回流更新 |
| `ech` | 字符串，可省 | ECH 钥匙铺域名：出现就必须是非空字符串、无空白、全小写、无尾点（不接受 `null`）；写盘时不写空值 |

### 路由键语法（`hosts` 与 `routes.content` 共用）

- 裸键 `github.com`：只认这个域名本身。
- 通配键 `*.githubusercontent.com`：认全部子域。
- **括号排除** `*.githubusercontent.com(viewscreen,copilot-proxy)`：从通配里把列出的子域标签让出去（交给别的行或直连）；排除项是相对裸键的紧邻子域标签，支持前导 `*` 做后缀匹配（如 `*-asset` 命中 `foo-asset`）。
- 每个 host 只命中一行，没有最长键裁决——子域要特殊对待就显式单列。

### `routes` 块 —— content 名单（读侧只认 `content` 一个键）

`content` 是字符串数组：列在里面的域 = **内容域**（建通道走竞速、全候选一 IP 一腿并发、首胜即收），查不到 = **会话域**（单通道串发、游标起步）。名字虽然叫 content，判定的其实是"用哪种拨号制度"。`routes` 若是对象以外的类型会整表报错；对象里 `content` 以外的键直接忽略（不报错、不打日志）。`content` 每项必须合规（规则同 `hosts`：非空、无空白、全小写、无尾点、不重复、通过路由键语法）。

### `intentTable` 块 —— 总机分诊表（人手可改）

对象形式，键 = 去向，值 = 网址模式数组。**键序无关**：读回时按 intercept → download → cache → shard 固定四键顺序装表；写回也按这个顺序。严格校验：去向名只允许这四键，值必须是非空字符串数组且每项非空、无首尾空白；出现非法键/空数组/非字符串/带首尾空白的模式都整表报错。整段缺失 = 空表，全部请求落直连。

模式语法（匹配前一律剥掉查询串 `?` 及其后内容，token/签名都在这段）：

| 写法 | 含义 |
| --- | --- |
| `collector.github.com` | 纯域名：该域任意路径都命中 |
| `github.com/` | 域名 + 精确路径：剥掉查询串后恰好是这个才命中（`github.com/` 就是"仅首页"） |
| `api.github.com/_private/browser/*` | 通配：`*` 匹配任意串 |
| `github.githubassets.com/*.{asset}` | 后缀字典：一条展开成多条（asset = js/mjs/css/woff/woff2/ttf/otf；media = png/jpg/jpeg/gif/webp/svg/mp4/webm/mov） |
| `*.{media}` | 通配后缀字典：任意域、路径以此类后缀结尾即命中 |

### 手改须知

- 三段都可直接手改，改完重启生效；写法必须全小写、无多余空白/尾点/重复项。
- 任何一处不合规（JSON 语法错、`ips` 缺失或为空、节点字段写坏、`content`/`intentTable` 不合法）都会在日志里写明位置与原因，本次空表直连（全部请求直连），原文件一个字节不动、不备份、不改写；修正后重启即恢复。
- 程序只在文件合法时写回：测速结果（latency）、运行期延迟回流。写回保持上面示例的排版（ip/hosts 各占一行、hosts 单行、测速 0 不写、空名单/intentTable 空表不写键）。装载无效的本次会话中，测速等落盘一律拒绝写。

---

## settings.json —— 开关、镜像表、游标与还原备份

键名一律 **camelCase**（这是落盘格式，别改）；容器级 `default` 管漏键（缺键取默认），字段类型严格按 schema 校验，任何字段写错类型整份报错。

```json
{
  "closeToTray": false,
  "mitm": false,
  "winRect": [523, 388, 1784, 1271],
  "githubPAC": false,
  "downloadPath": "D:\\下载",
  "downloadDoneHideWindow": false,
  "downloadOpenPage": true,
  "proxyBackup": "",
  "gitProxyBackup": "",
  "lastPac": "http://127.0.0.1:7811/proxy.pac",
  "lastIp": { "github.com": "140.82.114.6" },
  "workerMirrors": [
    { "url": "https://gh-proxy.org", "on": true, "template": "", "invalid": false }
  ],
  "encodingTable": { "raw.githubusercontent.com": "br" }
}
```

| 键 | 类型 / 默认 | 干什么 |
| --- | --- | --- |
| `closeToTray` | bool / false | 关窗不退出，缩回托盘 |
| `mitm` | bool / false | MITM 解密纠错开关（需先装 CA） |
| `winRect` | [i32;4] / [0,0,0,0] | 主窗口位置与大小，退出时记下次恢复 |
| `githubPAC` | bool / false | 分流接管：开 = 写 WinINET PAC + 接管 git 全局代理与 6 个 GitHub 域的 sslCAInfo |
| `downloadPath` | 字符串 / "" | 下载保存目录；下载页手填或目录选择框写入 |
| `downloadDoneHideWindow` | bool / false | 仅浏览器点下载地址**转交**的下载成功完成时自动缩回托盘；手输 URL 不触发 |
| `downloadOpenPage` | bool / **true** | 浏览器转交的下载开始时自动弹出窗口并切到下载页（旧文件缺此键视为开） |
| `proxyBackup` | 字符串 / "" | 我们接管前系统代理的原值备份（`http<1>https` 两段），撤管时还原、还原后清空 |
| `gitProxyBackup` | 字符串 / "" | git 全局 `http.proxy`/`https.proxy` 原值备份，同上 |
| `lastPac` | 字符串 / "" | 最后写入的 PAC URL，用于识别"系统里这条 PAC 是不是我们写的"——别家的不动 |
| `lastIp` | 对象（路由键 → IP） | 串发游标：每个路由键下一个优先尝试的 IP，成功驻留、失败作废。读侧只认对象，写侧恒按路由表全量键位、规范序输出（表外旧键自动丢弃） |
| `workerMirrors` | 数组 | 镜像注册表，语法见下 |
| `encodingTable` | 对象（域名 → 编码） | 压缩能力实测记忆：`"br"/"zstd"/"gzip"/"deflate"/"none"`；查不到 = 不知道 = 全发 br,zstd,gzip,deflate 后观察记下（去重、不覆盖手填） |

### `workerMirrors` 元素

| 字段 | 类型 / 默认 | 干什么 |
| --- | --- | --- |
| `url` | 字符串 | 镜像反代地址，须 `https://` 开头、无任何空白、无尾斜杠（读盘严格校验，界面写入时会自动 trim、去尾斜杠、去重） |
| `on` | bool / **true** | 是否进镜像链（不写此键视为启用） |
| `template` | 字符串 / "" | 用法模板：`{mirror}`/`{url}`/`{url_noscheme}`/`{url_enc}` 占位符；空 = 前缀拼接 `{mirror}/{url}`。新加镜像自动做用法试探，命中哪个模板就存哪个 |
| `invalid` | bool / false | 试探失败标红：不进链、不删条目，界面可改可删 |

数组元素必须是上述对象，纯字符串形态不再接受（如 `"https://gh-proxy.org"` 会整份报错）。

### 手改须知

- 全部键可直接手改；任何字段类型写错/JSON 语法错都会整份报错，本次用默认设置运行且拒绝写盘，原文件一个字节不动、不生成 `.bak`，也不去动系统代理与 git；改好重启即恢复。漏键取默认值。
- `downloadPath` 手填时直接写 Windows 形态（经界面或目录选择框写入时会自动清洗成统一形态；手改的值按原样使用）。
- 涉及系统接管（`githubPAC`、代理备份、`lastPac`）的三兄弟建议别手改——程序靠它们认领"哪些是我写的"，改乱可能导致撤管时清不掉或误清别家的。
- 写盘是全字段按固定键序整份输出（原子写，不留半份文件）；每次落盘后还会重新收紧文件 ACL 到当前用户。

---

## 一句话分工

- **routes.json** 管"**怎么连得快**"：IP 节点 + 实测延迟 + ECH + 内容域名单 + 分诊表。
- **settings.json** 管"**开什么、记住什么**"：开关、镜像表、串发游标、压缩能力记忆、系统接管备份。
- 两份文件都严格校验：写坏就明确报错、本次降级运行（空路由表直连 / 默认设置）、不写盘、不改原文件，改好重启即恢复。
