# 配置文件格式（settings.json / routes.json）

两个文件都放 exe 同目录，都可以手改，也都**为手改做了容错**：改坏只丢坏的那块，好的照常工作。字段与解析逻辑的代码出处：settings 在 `src/settings.rs`，routes 在 `src/robot/route_store.rs` 与 `src/robot/route.rs`。

**容错总则**：

- `settings.json`：单字段级容错（`lenient` 反序列化）——某个值写坏只回退该字段取默认，不连坐整份；**整份坏 JSON** 留底 `settings.json.bak` 并按 key 定位捞回关键字符串（如 git 代理备份）。启动读失败时本会话拒绝写盘，宁可不保存也不拿默认值覆盖你的文件。
- `routes.json`：段级容错（`parse_routes_tolerant`）——`ips` / `routes` / `intentTable` 三段各自解析，坏段只丢该段；有段被丢弃才备份 `routes.json.bak` 并写回清理后的表。健康启动一个字节都不动。
- 两份文件里**不认识的键一律忽略**，旧版本删掉的键留着也不报错。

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
| `ip` | 字符串 | **单个点分 IPv4**（每段 0~255）；网段写法（`1.2.3.0-999`）已下线，写范围段整条丢弃 |
| `hosts` | 字符串数组 | 该 IP 服务的路由键（语法见下）；全空白的键会被清掉，清完为空 = 整条节点丢弃（节点不服务任何路由键） |
| `latency` | 数值，可省 | 实测建连毫秒；**0 = 未测，写盘时 0 不写**；候选按它升序，未测垫底。测速按钮与每次拨号都会回流更新 |
| `ech` | 字符串，可省 | ECH 钥匙铺域名：有值 = 这个节点走加密 ClientHello 双信封拨号；写盘时空值不写 |

### 路由键语法（`hosts` 与 `routes.content` 共用）

- 裸键 `github.com`：只认这个域名本身。
- 通配键 `*.githubusercontent.com`：认全部子域。
- **括号排除** `*.githubusercontent.com(viewscreen,copilot-proxy)`：从通配里把列出的子域标签让出去（交给别的行或直连）；排除项是相对裸键的紧邻子域标签，支持前导 `*` 做后缀匹配（如 `*-asset` 命中 `foo-asset`）。
- 每个 host 只命中一行，没有最长键裁决——子域要特殊对待就显式单列。

### `routes` 块 —— content 名单（读侧只认 `content` 一个键）

`content` 是字符串数组：列在里面的域 = **内容域**（建通道走竞速、全候选一 IP 一腿并发、首胜即收），查不到 = **会话域**（单通道串发、游标起步）。名字虽然叫 content，判定的其实是"用哪种拨号制度"。其余键（老版本的 `mirrors`/`pac` 等）**读侧已停读**，留着只会在日志里提示一句"已停读"。

### `intentTable` 块 —— 总机分诊表（人手可改）

对象形式，键 = 去向，值 = 网址模式数组。**键序无关**：读回时按 intercept → download → cache → shard 固定四键顺序装表；写回也按这个顺序。非法行（去向名不认识、模式清单为空）丢弃——但这一段坏**不算**"有段写坏"，绝不为了清理你的手改表而写盘。整段缺失/写坏 = 空表，全部请求落直连（功能不断，失去分流特性），修好重启即恢复。

模式语法（匹配前一律剥掉查询串 `?` 及其后内容，token/签名都在这段）：

| 写法 | 含义 |
| --- | --- |
| `collector.github.com` | 纯域名：该域任意路径都命中 |
| `github.com/` | 域名 + 精确路径：剥掉查询串后恰好是这个才命中（`github.com/` 就是"仅首页"） |
| `api.github.com/_private/browser/*` | 通配：`*` 匹配任意串 |
| `github.githubassets.com/*.{asset}` | 后缀字典：一条展开成多条（asset = js/mjs/css/woff/woff2/ttf/otf；media = png/jpg/jpeg/gif/webp/svg/mp4/webm/mov） |
| `*.{media}` | 通配后缀字典：任意域、路径以此类后缀结尾即命中 |

### 手改须知

- 三段都可直接手改，改完重启生效。
- `ips` 坏行（IP 非法、hosts 全空）整条丢弃并计数；`routes.content` 重复域名/空域名丢该行；`intentTable` 非法行丢该行。
- 丢过东西才会触发备份 + 写回；启动健康时磁盘文件一个字节不动。
- 程序会写回这份文件：测速结果（latency）、运行期延迟回流。写回保持上面示例的排版（ip/hosts 各占一行、hosts 单行、测速 0 不写、空名单/intentTable 空表不写键）。

---

## settings.json —— 开关、镜像表、游标与还原备份

键名一律 **camelCase**（这是落盘格式，别改）；容器级 `default` 管漏键（缺键取默认），字段级 `lenient` 管坏值。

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
| `gitProxyBackup` | 字符串 / "" | git 全局 `http.proxy`/`https.proxy` 原值备份，同上；坏 JSON 捞回时优先救它 |
| `lastPac` | 字符串 / "" | 最后写入的 PAC URL，用于识别"系统里这条 PAC 是不是我们写的"——别家的不动 |
| `lastIp` | 对象（路由键 → IP） | 串发游标：每个路由键下一个优先尝试的 IP，成功驻留、失败作废。读侧兼容对象形态，写侧恒按路由表全量键位、规范序输出（表外旧键自动丢弃） |
| `workerMirrors` | 数组 | 镜像注册表，语法见下 |
| `encodingTable` | 对象（域名 → 编码） | 压缩能力实测记忆：`"br"/"zstd"/"gzip"/"deflate"/"none"`；查不到 = 不知道 = 全发 br,zstd,gzip,deflate 后观察记下（去重、不覆盖手填） |

### `workerMirrors` 元素

| 字段 | 类型 / 默认 | 干什么 |
| --- | --- | --- |
| `url` | 字符串 | 镜像反代地址，须 `https://` 开头且无空格（写入时自动 trim、去尾斜杠、去重） |
| `on` | bool / **true** | 是否进镜像链（不写此键视为启用） |
| `template` | 字符串 / "" | 用法模板：`{mirror}`/`{url}`/`{url_noscheme}`/`{url_enc}` 占位符；空 = 前缀拼接 `{mirror}/{url}`。新加镜像自动做用法试探，命中哪个模板就存哪个 |
| `invalid` | bool / false | 试探失败标红：不进链、不删条目，界面可改可删 |

数组元素还兼容**纯字符串**形态（旧格式）：`"https://gh-proxy.org"` 等价于只有 url 的对象。

### 手改须知

- 全部键可直接手改；单键写坏只影响该键。
- `downloadPath` 手填时直接写 Windows 形态（经界面或目录选择框写入时会自动清洗成统一形态；手改的值按原样使用）。
- 涉及系统接管（`githubPAC`、代理备份、`lastPac`）的三兄弟建议别手改——程序靠它们认领"哪些是我写的"，改乱可能导致撤管时清不掉或误清别家的。
- 写盘是全字段按固定键序整份输出（原子写，不留半份文件）；每次落盘后还会重新收紧文件 ACL 到当前用户。

---

## 一句话分工

- **routes.json** 管"**怎么连得快**"：IP 节点 + 实测延迟 + ECH + 内容域名单 + 分诊表。
- **settings.json** 管"**开什么、记住什么**"：开关、镜像表、串发游标、压缩能力记忆、系统接管备份。
- 两边都为手改做了兜底：settings 丢键保命、routes 丢段保命——改坏了最多损失那一项功能，不会起不来。
