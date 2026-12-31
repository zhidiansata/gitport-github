# 编译说明

## 1. 安装工具

| 工具 | 下载地址 | 安装注意 |
|---|---|---|
| Rust (msvc) | https://rustup.rs | 默认选项即 msvc host |
| VS BuildTools | https://visualstudio.microsoft.com/zh-hans/downloads/ 页面底部“所有下载” → Build Tools for Visual Studio | 勾选 **“使用 C++ 的桌面开发”** |
| LLVM | https://github.com/llvm/llvm-project/releases（LLVM-xx.x.x-win64.exe） | 记住安装目录（默认 `C:\Program Files\LLVM`） |

## 2. 填写四处本机路径（前三处在 `.cargo/config.toml` 的 `[env]`）

把等号右边换成你的路径（示例为当前机器值；TOML 单引号字面量，单反斜杠原样写）。

### ① LLVM clang-cl → CC 四行

```toml
CC  = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
CXX = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
CC_x86_64_pc_windows_msvc  = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
CXX_x86_64_pc_windows_msvc = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
```

### ②③ MSVC 头文件/库 → INCLUDE 与 LIB

```toml
INCLUDE = '<MSVC工具集>\include;<WindowsSDK>\Include\<版本>\ucrt;<WindowsSDK>\Include\<版本>\um;<WindowsSDK>\Include\<版本>\shared;<WindowsSDK>\Include\<版本>\winrt;<WindowsSDK>\Include\<版本>\cppwinrt'
LIB     = '<MSVC工具集>\lib\x64;<WindowsSDK>\Lib\<版本>\ucrt\x64;<WindowsSDK>\Lib\<版本>\um\x64'
```

占位符查询（cmd）：

```bat
"C:\Program Files (x86)\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -property installationPath
```

| 占位符 | 取值 |
| --- | --- |
| `<MSVC工具集>` | VS 根 + `\VC\Tools\MSVC\` 下挑**完整**版本目录（`include` 与 `lib\x64` 都在；残缺版本如 v145 会导致编译失败） |
| `<WindowsSDK>` | `C:\Program Files (x86)\Windows Kits\10`，`<版本>` 取 `Include` 下最新版本号 |

拼好后示例：

```toml
INCLUDE = 'D:\Runtimelibrary\Visual Studio\buildtools\VC\Tools\MSVC\14.44.35207\include;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\ucrt;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\um;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\shared;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\winrt;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\cppwinrt'
LIB     = 'D:\Runtimelibrary\Visual Studio\buildtools\VC\Tools\MSVC\14.44.35207\lib\x64;C:\Program Files (x86)\Windows Kits\10\Lib\10.0.26100.0\ucrt\x64;C:\Program Files (x86)\Windows Kits\10\Lib\10.0.26100.0\um\x64'
```

### ④ Ninja / nasm → 加入 PATH

BoringSSL 编译会调用 `ninja.exe` 和 `nasm.exe`，用 `where` 确认：

```bat
where ninja
where nasm
```

找不到时：

- `ninja.exe` 位于 `<VS根>\Common7\IDE\CommonExtensions\Microsoft\CMake\Ninja`（装 C++ 工作负载即有）。
- `nasm.exe` 从 https://www.nasm.us/ 安装，或在 VS 安装器勾选 NASM 组件，均需加入 PATH。

## 3. 编译

```bat
cargo build                 ; 开发构建
cargo build --release       ; 发布构建（惯例：零警告）
cargo test                  ; 全量测试
```

## 4. config 里固化的坑，勿删

| 配置 | 为什么 | 注意 |
| --- | --- | --- |
| `CC`/`CXX` 四行必须是 clang-cl | 本机 MSVC 工具集的 `cl.exe`/`link.exe` 在项目子树内被 cargo 构建脚本拉起时会报 D8050/LNK1104，clang-cl 的 IO 模式不受影响 | 切回原生 MSVC 的条件：子树文件监控消失且 v145 修复完好，再删四行验证 |
| `INCLUDE`/`LIB` 指向完整 v143(14.44) + SDK 10.0.26100.0 | v145(14.51) 更新残缺，需指向完整版本，避免 clang-cl 找不到头文件或 libclang 探测到空目录 | 换版本时同步修改 |
| `CMAKE_GENERATOR = "Ninja"` | MSBuild 的 VS 生成器跑 nasm 会报 `XamlTaskFactory … 客户端没有所需的特权`；Ninja 直接调 nasm | 前提是 `ninja.exe`/`nasm.exe` 在 PATH |
| `[profile.dev.package.boring-sys]` 的 `opt-level = 1` + `debug = 0` | 避免 boring-sys 走 Debug CRT 导致 `LNK2019 __imp__CrtDbgReport` | 只影响 boring-sys，不影响主 crate 调试信息 |
