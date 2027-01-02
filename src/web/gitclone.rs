//! 下载页“克隆仓库”：临时给 git clone 子进程传代理与 CA 参数，不修改任何 git 配置。

use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{LazyLock, Mutex};

use serde::Serialize;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct CloneStatus {
    running: bool,
    finished: bool,
    ok: bool,
    canceled: bool,
    target: String,
    progress: String,
    message: String,
    error: String,
}

struct State {
    status: Option<CloneStatus>,
    pid: Option<u32>,
    cancel_requested: bool,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(|| {
    Mutex::new(State {
        status: None,
        pid: None,
        cancel_requested: false,
    })
});

fn lock_state() -> std::sync::MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(|p| p.into_inner())
}

/// 校验 URL 并从最后一段路径提取仓库目录名（去掉 .git）。
fn repo_name_from_url(url: &str) -> Result<String, String> {
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return Err("仓库 URL 须以 http:// 或 https:// 开头".to_string());
    }
    let cut = url.find(|c| c == '?' || c == '#').unwrap_or(url.len());
    let body = &url[..cut];
    let path = body
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/').map(|(_, p)| p))
        .unwrap_or("");
    let trimmed = path.trim_end_matches('/');
    let mut parts = trimmed.rsplit('/');
    let seg = parts.next().unwrap_or("");
    if parts.next().map_or(true, |p| p.is_empty()) {
        return Err("无法从 URL 解析仓库名".to_string());
    }
    let name = seg.strip_suffix(".git").unwrap_or(seg).trim();
    if name.is_empty() {
        return Err("无法从 URL 解析仓库名".to_string());
    }
    if name == "."
        || name == ".."
        || name
            .chars()
            .any(|c| c.is_control() || r#"<>:"/\|?*"#.contains(c))
    {
        return Err(format!("仓库名不合法: {name}"));
    }
    Ok(name.to_string())
}

fn stop_pid(pid: u32) {
    let mut cmd = Command::new("taskkill");
    cmd.args(["/PID", &pid.to_string(), "/T", "/F"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let _ = cmd.status();
}

fn flush_line(pending: &mut Vec<u8>, lines: &mut Vec<String>) {
    if pending.is_empty() {
        return;
    }
    let line = String::from_utf8_lossy(pending).trim().to_string();
    pending.clear();
    if line.is_empty() {
        return;
    }
    lines.push(line.clone());
    if lines.len() > 30 {
        lines.remove(0);
    }
    let shown: String = line.chars().take(200).collect();
    let mut st = lock_state();
    if let Some(s) = st.status.as_mut() {
        if s.running {
            s.progress = shown;
        }
    }
}

fn run_clone(mut child: Child, target: String) {
    let mut lines: Vec<String> = Vec::new();
    if let Some(mut err) = child.stderr.take() {
        let mut buf = [0u8; 4096];
        let mut pending: Vec<u8> = Vec::new();
        loop {
            match err.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    for &b in &buf[..n] {
                        if b == b'\r' || b == b'\n' {
                            flush_line(&mut pending, &mut lines);
                        } else if pending.len() < 4096 {
                            pending.push(b);
                        }
                    }
                }
                Err(_) => break,
            }
        }
        flush_line(&mut pending, &mut lines);
    }
    let waited = child.wait();
    let mut st = lock_state();
    let canceled = st.cancel_requested;
    st.pid = None;
    st.cancel_requested = false;
    if let Some(s) = st.status.as_mut() {
        s.running = false;
        s.finished = true;
        s.progress.clear();
        if canceled {
            s.ok = false;
            s.canceled = true;
            s.message = "已取消".to_string();
            s.error.clear();
        } else {
            match waited {
                Ok(exit) if exit.success() => {
                    s.ok = true;
                    s.canceled = false;
                    s.message = format!("克隆完成: {target}");
                    s.error.clear();
                }
                Ok(exit) => {
                    s.ok = false;
                    s.canceled = false;
                    s.message = format!("克隆失败(退出码 {})", exit.code().unwrap_or(-1));
                    let tail: Vec<String> = lines
                        .iter()
                        .rev()
                        .take(8)
                        .rev()
                        .cloned()
                        .collect();
                    s.error = tail.join("\n");
                }
                Err(e) => {
                    s.ok = false;
                    s.canceled = false;
                    s.message = "克隆失败".to_string();
                    s.error = format!("等待 git 退出失败: {e}");
                }
            }
        }
    }
}

/// 启动一次克隆；同一时刻只允许一个克隆任务。
pub fn start(url: &str) -> Result<(), String> {
    let url = url.trim();
    let repo = repo_name_from_url(url)?;
    let save_dir = crate::settings::download_path()?;
    let save_dir = save_dir.trim();
    if save_dir.is_empty() {
        return Err("请先填写保存目录".to_string());
    }
    let save_path = PathBuf::from(save_dir);
    std::fs::create_dir_all(&save_path).map_err(|e| format!("创建保存目录失败: {e}"))?;
    let target = save_path.join(&repo);
    if target.exists() {
        return Err(format!("目标目录已存在: {}", target.display()));
    }
    let proxy = format!("http://127.0.0.1:{}", crate::base::proxy_port());
    let ca = crate::settings::exe_dir().join("ca.crt");
    let mut cmd = Command::new("git");
    cmd.arg("-c")
        .arg(format!("http.proxy={proxy}"))
        .arg("-c")
        .arg(format!("https.proxy={proxy}"))
        .arg("-c")
        .arg(format!("http.sslCAInfo={}", ca.to_string_lossy()))
        .arg("clone")
        .arg("--progress")
        .arg("--")
        .arg(url)
        .arg(&target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let target_str = target.to_string_lossy().to_string();
    {
        let mut st = lock_state();
        if st.pid.is_some() || st.status.as_ref().is_some_and(|s| s.running) {
            return Err("已有克隆任务进行中".to_string());
        }
        let child = cmd.spawn().map_err(|e| format!("git 不可用: {e}"))?;
        let pid = child.id();
        st.pid = Some(pid);
        st.cancel_requested = false;
        st.status = Some(CloneStatus {
            running: true,
            finished: false,
            ok: false,
            canceled: false,
            target: target_str.clone(),
            progress: String::new(),
            message: "克隆中…".to_string(),
            error: String::new(),
        });
        drop(st);
        // 线程创建失败时结束子进程并回滚状态。
        if let Err(e) = std::thread::Builder::new()
            .name("git-clone".to_string())
            .spawn(move || run_clone(child, target_str))
        {
            stop_pid(pid);
            let mut st = lock_state();
            st.pid = None;
            st.status = None;
            return Err(format!("克隆线程创建失败: {e}"));
        }
    }
    Ok(())
}

/// 当前克隆状态；没有任务时只返回 running=false。
pub fn status() -> serde_json::Value {
    let st = lock_state();
    match &st.status {
        Some(s) => match serde_json::to_value(s) {
            Ok(v) => v,
            Err(_) => serde_json::json!({"running": false}),
        },
        None => serde_json::json!({"running": false}),
    }
}

/// 取消正在运行的克隆任务并结束整个进程树。
pub fn cancel() -> Result<(), String> {
    let pid = {
        let mut st = lock_state();
        if st.pid.is_none() || st.status.as_ref().map_or(true, |s| !s.running) {
            return Err("没有正在运行的克隆任务".to_string());
        }
        st.cancel_requested = true;
        if let Some(s) = st.status.as_mut() {
            s.message = "正在取消…".to_string();
        }
        st.pid
    };
    if let Some(pid) = pid {
        stop_pid(pid);
    }
    Ok(())
}

/// 程序退出时结束仍在跑的克隆进程树。
pub fn kill_on_exit() {
    let pid = {
        let st = lock_state();
        st.pid
    };
    if let Some(pid) = pid {
        stop_pid(pid);
    }
}

#[cfg(test)]
#[path = "../tests/gitclone.rs"]
mod tests;
