# 编译说明

## 1. 下载并安装三个工具

| 工具 | 下载地址 | 安装注意 |
|---|---|---|
| Rust (msvc) | https://rustup.rs | 默认选项即 msvc host |
| VS BuildTools | https://visualstudio.microsoft.com/zh-hans/downloads/ 页面底部"所有下载" → Build Tools for Visual Studio | 勾选 **"使用 C++ 的桌面开发"** 工作负载 |
| LLVM | https://github.com/llvm/llvm-project/releases （下 LLVM-xx.x.x-win64.exe） | 记住安装目录（默认 `C:\Program Files\LLVM`） |

## 2. 编译需要四处本机路径，前三处在 `.cargo/config.toml` 的 `[env]` 段

打开 `.cargo/config.toml`，把等号右边换成你的路径（示例为当前机器的值；TOML 单引号字面量，单反斜杠原样写）：

### ① LLVM 的 clang-cl → 填进 CC 四行

```toml
CC  = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
CXX = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
CC_x86_64_pc_windows_msvc  = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
CXX_x86_64_pc_windows_msvc = 'D:\Runtimelibrary\Visual Studio\LLVM\bin\clang-cl.exe'
```

### ②③ MSVC 头文件/库 → 填进 INCLUDE 和 LIB

```toml
INCLUDE = '<MSVC工具集>\include;<WindowsSDK>\Include\<版本>\ucrt;<WindowsSDK>\Include\<版本>\um;<WindowsSDK>\Include\<版本>\shared;<WindowsSDK>\Include\<版本>\winrt;<WindowsSDK>\Include\<版本>\cppwinrt'
LIB     = '<MSVC工具集>\lib\x64;<WindowsSDK>\Lib\<版本>\ucrt\x64;<WindowsSDK>\Lib\<版本>\um\x64'
```

两个占位符这样查（cmd 执行）：

```bat
"C:\Program Files (x86)\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -property installationPath
```

- `<MSVC工具集>` = 输出的 VS 根 + `\VC\Tools\MSVC\` 下挑**完整**的版本目录（`include` 和 `lib\x64` 都在才算；残缺的更新段如 v145 会让编译莫名失败）
- `<WindowsSDK>` = `C:\Program Files (x86)\Windows Kits\10`，`<版本>` = 其 `Include` 下最新版本号

拼好后的完整示例：

```toml
INCLUDE = 'D:\Runtimelibrary\Visual Studio\buildtools\VC\Tools\MSVC\14.44.35207\include;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\ucrt;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\um;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\shared;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\winrt;C:\Program Files (x86)\Windows Kits\10\Include\10.0.26100.0\cppwinrt'
LIB     = 'D:\Runtimelibrary\Visual Studio\buildtools\VC\Tools\MSVC\14.44.35207\lib\x64;C:\Program Files (x86)\Windows Kits\10\Lib\10.0.26100.0\ucrt\x64;C:\Program Files (x86)\Windows Kits\10\Lib\10.0.26100.0\um\x64'
```

### ④ Ninja/nasm → 需在系统 PATH（不写进 config）

BoringSSL 编译时 CMake 调 `ninja.exe` 和 `nasm.exe`（VS BuildTools 自带），用 `where` 确认能找到：

```bat
where ninja
where nasm
```

找不到时：ninja 在 `<VS根>\Common7\IDE\CommonExtensions\Microsoft\CMake\Ninja`（BuildTools 装 C++ 工作负载即有），把该目录加进系统 PATH；nasm 本机是单独放的（https://www.nasm.us/ 下载，或 VS 安装器勾选 NASM 组件），同样加进 PATH。

## 3. 编译

```bat
cargo build                 ; 开发构建
cargo build --release       ; 发布构建（惯例：零警告）
cargo test                  ; 全量测试
```

## 4. config 里已固化的坑，别删

- `CMAKE_GENERATOR = "Ninja"`：MSBuild 18 的 VS 生成器跑 nasm 会报特权错误，BoringSSL 编译中断
- `[profile.dev.package.boring-sys]` opt-level=1/debug=0：不设则 CMake 走 Debug CRT，链接报 `LNK2019 __imp__CrtDbgReport`
- CC 必须是 clang-cl：cl.exe 在项目子树内被构建脚本拉起会报 D8050/LNK1104（背景见 config.toml 注释）
- INCLUDE/LIB 必须指向**完整**版本：残缺版本会让 clang-cl 找不到头文件
