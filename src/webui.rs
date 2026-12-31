//! 管理界面：axum 服务与内嵌前端，本地防护见 localGuard。
use crate::base;
use crate::logger::Logger;
use crate::settings;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const INDEX_HTML: &str = include_str!("web/index.html");
const STYLE_CSS: &str = include_str!("web/style.css");
const APP_JS: &str = include_str!("web/app.js");

#[derive(Clone)]
pub struct App {
    pub logs: Arc<Logger>,
    /// CA 是否就绪。
    pub ca_ready: bool,
    pub dir: String, // exe 目录（CA 证书所在）
    pub version: &'static str,
}

/// 下载进度快照及完成状态。
struct DlStatus {
    snap: serde_json::Value,
    ts: u64,
    finished: bool,
}

static DL_STATUS: std::sync::Mutex<Option<DlStatus>> = std::sync::Mutex::new(None);

/// 新下载前清空旧进度状态。
pub(crate) fn reset_download_status() {
    *crate::base::lock(&DL_STATUS) = None;
}

/// 判断进度上报是否触发自动收窗。
fn should_hide_window(snap: &serde_json::Value, prev_finished: bool, hide_setting: bool) -> bool {
    if !hide_setting || prev_finished {
        return false;
    }
    let handoff = snap.get("handoff").and_then(|v| v.as_bool()).unwrap_or(false);
    let finished = snap.get("finished").and_then(|v| v.as_bool()).unwrap_or(false);
    let stage = snap.get("stage").and_then(|v| v.as_str()).unwrap_or("");
    let error = snap.get("error").and_then(|v| v.as_str()).unwrap_or("");
    handoff && finished && stage == "完成" && error.is_empty()
}

fn local_origin_for(o: &str, port: u16) -> bool {
    let lower = o.to_lowercase();
    let o = lower.trim_end_matches('/');
    ["127.0.0.1", "localhost"].iter().any(|h| {
        let base = format!("http://{h}:{port}");
        let bare = format!("http://{h}");
        // 默认端口 80 时 Origin 只有裸主机。
        o == base
            || o.starts_with(&format!("{base}/"))
            || (port == 80 && (o == bare || o.starts_with(&format!("{bare}/"))))
    })
}

fn local_origin(o: &str) -> bool {
    local_origin_for(o, base::webui_port())
}

/// 写操作来源校验：浏览器同源或本机脚本带专用请求头。
fn same_site_write(headers: &HeaderMap) -> bool {
    if let Some(o) = headers.get("origin").and_then(|v| v.to_str().ok()) {
        return local_origin(o);
    }
    if let Some(ref_uri) = headers.get("referer").and_then(|v| v.to_str().ok()) {
        return local_origin(ref_uri);
    }
    headers
        .get("x-gitport-request")
        .and_then(|v| v.to_str().ok())
        .map(|v| v == "1")
        .unwrap_or(false)
}

async fn local_guard(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let host = req
        .headers()
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !matches!(
        crate::server::host_only(&host.to_lowercase()),
        "127.0.0.1" | "localhost"
    ) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    let m = req.method().clone();
    if m != Method::GET && m != Method::HEAD && !same_site_write(req.headers()) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    next.run(req).await
}

pub async fn serve(app: Arc<App>) -> Result<(), String> {
    let router = axum::Router::new()
        .route("/", axum::routing::get(index))
        .route("/style.css", axum::routing::get(style))
        .route("/app.js", axum::routing::get(app_js))
        .route("/proxy.pac", axum::routing::get(proxy_pac))
        .route("/api/status", axum::routing::get(api_status))
        .route("/api/logs", axum::routing::get(api_logs))
        .route("/api/logs/clear", axum::routing::post(api_logs_clear))
        .route("/api/mitm", axum::routing::post(api_mitm))
        .route("/api/settings", axum::routing::get(api_settings))
        .route(
            "/api/settings/autostart",
            axum::routing::post(api_autostart),
        )
        .route(
            "/api/settings/closeToTray",
            axum::routing::post(api_close_to_tray),
        )
        .route(
            "/api/settings/downloadDoneHide",
            axum::routing::post(api_download_done_hide),
        )
        .route(
            "/api/settings/downloadOpen",
            axum::routing::post(api_download_open),
        )
        .route(
            "/api/settings/downloadPath",
            axum::routing::post(api_download_path),
        )
        .route(
            "/api/download",
            axum::routing::post(api_download_start).get(api_download_status),
        )
        .route(
            "/api/download/pick-folder",
            axum::routing::post(api_pick_folder),
        )
        .route(
            "/api/download/open-folder",
            axum::routing::post(api_open_folder),
        )
        .route(
            "/api/settings/workerMirrors",
            axum::routing::post(api_worker_mirrors),
        )
        .route(
            "/api/settings/githubPAC",
            axum::routing::post(api_github_pac),
        )
        .route(
            "/api/settings/gitAccel",
            axum::routing::post(api_git_accel),
        )
        .route("/api/show", axum::routing::post(api_show))
        .route(
            "/api/probe",
            axum::routing::get(api_probe_status).post(api_probe),
        )
        .with_state(app.clone())
        .layer(axum::middleware::from_fn(local_guard));
    let port = base::webui_port();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .map_err(|e| format!("管理界面端口 {port} 绑定失败: {e}"))?;
    axum::serve(listener, router)
        .await
        .map_err(|e| format!("webui 服务退出: {e}"))
}

fn no_store(headers: &mut axum::http::HeaderMap) {
    headers.insert("cache-control", HeaderValue::from_static("no-store"));
    headers.insert("content-type", HeaderValue::from_static("application/json"));
}

fn write_json<T: Serialize>(v: &T) -> Response {
    let mut resp = axum::Json(v).into_response();
    no_store(resp.headers_mut());
    resp
}

/// 统一 API 成功与错误应答。
fn ok_json() -> Response {
    write_json(&serde_json::json!({"ok": true}))
}

fn err_json(e: impl Serialize) -> Response {
    write_json(&serde_json::json!({"ok": false, "error": e}))
}

async fn index() -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("cache-control", HeaderValue::from_static("no-cache"));
    headers.insert("x-frame-options", HeaderValue::from_static("DENY"));
    // CSP 限制为 self，允许内联脚本。
    headers.insert(
        "content-security-policy",
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'",
        ),
    );
    headers.insert(
        "content-type",
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    (headers, INDEX_HTML).into_response()
}

/// 静态资源响应：no-cache 与 MIME。
fn static_asset<T: axum::response::IntoResponse>(body: T, mime: &'static str) -> Response {
    let mut resp = body.into_response();
    let h = resp.headers_mut();
    h.insert("cache-control", HeaderValue::from_static("no-cache"));
    h.insert("content-type", HeaderValue::from_static(mime));
    resp
}

async fn style() -> Response {
    static_asset(STYLE_CSS, "text/css; charset=utf-8")
}

async fn app_js() -> Response {
    static_asset(APP_JS, "application/javascript; charset=utf-8")
}
/// 生成分流 PAC，拉黑统计信标。
const PAC_BLOCKED: &[&str] = &["google-analytics.com", "analytics.google.com"];

fn pac_script() -> String {
    let proxy_hosts = crate::robot::route::pac_lists();
    let domains = if settings::github_pac() {
        proxy_hosts
    } else {
        Vec::new()
    };
    let proxy = format!("PROXY 127.0.0.1:{}", base::proxy_port());
    let list = domains
        .iter()
        .map(|d| format!("'{d}'"))
        .collect::<Vec<_>>()
        .join(",");
    let block_list = PAC_BLOCKED
        .iter()
        .map(|d| format!("'{d}'"))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "// GitPort GitHub 分流 PAC —— 由工作台按开关动态生成, 勿手改\n\
function FindProxyForURL(url, host) {{\n\
  var h = (host + '').toLowerCase();\n\
  var bl = [{block_list}];\n\
  for (var i = 0; i < bl.length; i++) {{\n\
    var d = bl[i];\n\
    if (h === d || (h.length > d.length && h.lastIndexOf('.' + d) === h.length - d.length - 1)) return 'PROXY 127.0.0.1:9';\n\
  }}\n\
  if (fpMatch(h)) return '{proxy}; DIRECT';\n\
  return 'DIRECT';\n\
}}\n\
function fpMatch(h) {{\n\
  var l = [{list}];\n\
  for (var i = 0; i < l.length; i++) {{\n\
    var d = l[i];\n\
    if (h === d) return true;\n\
    if (h.length > d.length && h.lastIndexOf('.' + d) === h.length - d.length - 1) return true;\n\
  }}\n\
  return false;\n\
}}\n"
    )
}

async fn proxy_pac() -> Response {
    (
        [
            ("content-type", "application/x-ns-proxy-autoconfig"),
            ("cache-control", "no-cache"),
        ],
        pac_script(),
    )
        .into_response()
}

#[derive(Serialize)]
// 键名使用 camelCase。
#[serde(rename_all = "camelCase")]
struct StatusResp {
    version: String,
    running: bool,
    port: u16,
    mitm: bool,
    domain_count: usize,
    /// 路由展开后的 IP 总数。
    pool_total: usize,
}

async fn api_status(State(st): State<Arc<App>>) -> Response {
    let domain_count = crate::robot::route::route_count();
    let pool_total: usize = crate::robot::route::ip_count();
    write_json(&StatusResp {
        version: st.version.to_string(),
        running: crate::server::running(),
        port: base::proxy_port(),
        mitm: settings::mitm(),
        domain_count,
        pool_total,
    })
}

async fn api_probe_status() -> Response {
    write_json(&serde_json::json!({
        "running": crate::robot::probe::PROBE_RUNNING.load(std::sync::atomic::Ordering::SeqCst),
        "report": crate::robot::probe::probe_report(),
    }))
}

async fn api_probe(State(st): State<Arc<App>>) -> Response {
    let log = st.logs.log_fn();
    if !crate::robot::probe::probe_begin() {
        return text_plain("IP 测速已在后台进行中，请等当前测速结束（进度见运行日志页）");
    }
    tokio::spawn(async move {
        // 守卫确保 panic 或提前返回时复位进行中标志。
        let _done = crate::robot::probe::ProbeGuard;
        let report = crate::robot::probe::probe_serial_domains(&log).await;
        crate::robot::probe::set_probe_report(Some(report));
    });
    text_plain(
        "IP 串发测速已在后台开始：逐 IP 串发建通道（建完即断），建连耗时写入排序基线并清空游标。\
             进度与结果见「运行日志」页，关闭窗口进托盘不影响任务。",
    )
}

/// text/plain 无缓存应答。
fn text_plain(msg: &str) -> Response {
    (
        [
            ("content-type", "text/plain; charset=utf-8"),
            ("cache-control", "no-store"),
        ],
        msg.to_string(),
    )
        .into_response()
}

#[derive(Deserialize)]
struct LogsQuery {
    after: Option<u64>,
}

async fn api_logs(State(st): State<Arc<App>>, Query(q): Query<LogsQuery>) -> Response {
    let after = q.after.unwrap_or(0);
    let (raw, latest) = st.logs.since(after);
    write_json(&serde_json::json!({ "logs": raw, "latest": latest }))
}

async fn api_logs_clear(State(st): State<Arc<App>>) -> Response {
    st.logs.clear();
    ok_json()
}

#[derive(Deserialize)]
struct OnBody {
    on: bool,
}

#[derive(Deserialize)]
struct WorkerMirrorsBody {
    /// 镜像注册表清单。
    mirrors: Vec<crate::settings::WorkerMirror>,
}

/// 保存镜像表：校验、去重并落盘。
async fn api_worker_mirrors(
    axum::Json(body): axum::Json<WorkerMirrorsBody>,
) -> Response {
    match settings::set_worker_mirrors(body.mirrors) {
        Ok(()) => write_json(
            &serde_json::json!({"ok": true, "workerMirrors": settings::worker_mirrors()}),
        ),
        Err(e) => err_json(e),
    }
}

#[cfg(test)]
#[path = "tests/webui.rs"]
mod tests;

async fn api_mitm(State(st): State<Arc<App>>, axum::Json(body): axum::Json<OnBody>) -> Response {
    if body.on && !st.ca_ready {
        return err_json("CA 未初始化");
    }
    let prev = settings::mitm();
    if let Err(e) = settings::set_mitm(body.on) {
        return err_json(e);
    }
    if body.on {
        if let Err(e) = crate::certgen::install_ca(&st.dir) {
            // 证书安装失败时恢复开关。
            let _ = settings::set_mitm(prev);
            return err_json(e);
        }
    }
    st.logs.log(&format!(
        "MITM 解密纠错已{}",
        if body.on {
            "开启(浏览器需重启一次生效)"
        } else {
            "关闭"
        }
    ));
    ok_json()
}

#[derive(Serialize)]
// 键名使用 camelCase。
#[serde(rename_all = "camelCase")]
struct SettingsResp {
    autostart: bool,
    close_to_tray: bool,
    #[serde(rename = "githubPAC")]
    github_pac: bool,
    /// git 加速独立开关。
    git_accel: bool,
    download_path: String,
    download_done_hide_window: bool,
    download_open_page: bool,
    worker_mirrors: Vec<crate::settings::WorkerMirror>,
}

async fn api_settings() -> Response {
    write_json(&SettingsResp {
        autostart: settings::autostart_enabled(),
        close_to_tray: settings::close_to_tray(),
        github_pac: settings::github_pac(),
        git_accel: settings::git_accel(),
        download_path: settings::download_path(),
        download_done_hide_window: settings::download_done_hide_window(),
        download_open_page: settings::download_open_page(),
        worker_mirrors: settings::worker_mirrors(),
    })
}

/// 弹出系统目录选择框并立即保存结果。
async fn api_pick_folder() -> Response {
    let picked = tokio::task::spawn_blocking(pick_folder_blocking)
        .await
        .ok()
        .flatten();
    match picked {
        Some(path) => match settings::set_download_path(path.clone()) {
            Ok(()) => write_json(&serde_json::json!({"ok": true, "path": path})),
            Err(e) => err_json(e),
        },
        None => write_json(&serde_json::json!({"ok": false, "canceled": true})),
    }
}

#[derive(Deserialize)]
struct OpenFolderBody {
    path: String,
}

/// 用资源管理器打开保存文件夹，不存在则报错。
async fn api_open_folder(axum::Json(body): axum::Json<OpenFolderBody>) -> Response {
    let path = body.path.trim().to_string();
    if path.is_empty() {
        return err_json("请先填写保存文件夹");
    }
    if !std::path::Path::new(&path).is_dir() {
        return err_json(format!("文件夹不存在: {path}"));
    }
    match std::process::Command::new("explorer").arg(&path).spawn() {
        Ok(_) => ok_json(),
        Err(e) => err_json(format!("打开失败: {e}")),
    }
}

/// 打开文件夹选择对话框，取消返回 None。
fn pick_folder_blocking() -> Option<String> {
    use windows::core::w;
    use windows::Win32::Foundation::HWND;
    use windows::Win32::System::Com::{
        CoCreateInstance, CoInitializeEx, CoUninitialize, CLSCTX_ALL, COINIT_APARTMENTTHREADED,
    };
    use windows::Win32::UI::Shell::{
        FileOpenDialog, IFileOpenDialog, FOS_PATHMUSTEXIST, FOS_PICKFOLDERS, SIGDN_FILESYSPATH,
    };
    unsafe {
        let init = CoInitializeEx(None, COINIT_APARTMENTTHREADED);
        let picked = (|| -> windows::core::Result<String> {
            let dlg: IFileOpenDialog = CoCreateInstance(&FileOpenDialog, None, CLSCTX_ALL)?;
            dlg.SetOptions(FOS_PICKFOLDERS | FOS_PATHMUSTEXIST)?;
            dlg.SetTitle(w!("选择下载保存文件夹"))?;
            dlg.Show(Some(HWND::default()))?;
            let item = dlg.GetResult()?;
            let name = item.GetDisplayName(SIGDN_FILESYSPATH)?;
            Ok(String::from_utf16_lossy(name.as_wide()))
        })();
        if init.is_ok() {
            CoUninitialize();
        }
        picked.ok()
    }
}

async fn api_show() -> Response {
    // 界面已死的旧实例返回 ok:false 并退出。
    if crate::desktop::ui_dead() {
        crate::desktop::quit_via_proxy();
        err_json("界面不可用, 旧实例退出中")
    } else if crate::desktop::show_via_proxy() {
        ok_json()
    } else {
        err_json("无窗口(headless 或事件循环未就绪)")
    }
}

/// 开关类设置统一应答。
fn on_flag_response(r: Result<(), String>) -> Response {
    match r {
        Ok(_) => ok_json(),
        Err(e) => err_json(e),
    }
}

async fn api_autostart(axum::Json(body): axum::Json<OnBody>) -> Response {
    on_flag_response(settings::set_autostart(body.on))
}

async fn api_close_to_tray(axum::Json(body): axum::Json<OnBody>) -> Response {
    on_flag_response(settings::set_close_to_tray(body.on))
}

/// 下载完成后自动收窗。
async fn api_download_done_hide(axum::Json(body): axum::Json<OnBody>) -> Response {
    on_flag_response(settings::set_download_done_hide_window(body.on))
}

async fn api_download_open(axum::Json(body): axum::Json<OnBody>) -> Response {
    on_flag_response(settings::set_download_open_page(body.on))
}

/// 修改默认下载目录。
#[derive(Deserialize)]
struct DownloadPathBody {
    path: String,
}

async fn api_download_path(axum::Json(body): axum::Json<DownloadPathBody>) -> Response {
    match settings::set_download_path(body.path) {
        Ok(()) => ok_json(),
        Err(e) => err_json(e),
    }
}

/// 下载页手输 URL 交给内置下载器。
#[derive(Deserialize)]
struct DownloadStartBody {
    url: String,
}

async fn api_download_start(
    State(st): State<Arc<App>>,
    axum::Json(body): axum::Json<DownloadStartBody>,
) -> Response {
    let url = body.url.trim();
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return err_json("URL 须以 http(s):// 开头");
    }
    match crate::server::mitm::download::start(url.to_string(), false, st.logs.log_fn()) {
        Ok(()) => ok_json(),
        Err(e) => err_json(e),
    }
}

/// 写入内存进度快照，按需触发自动收窗。
pub(crate) fn report_download_status(body: serde_json::Value) {
    let finished = body.get("finished").and_then(|v| v.as_bool()).unwrap_or(false);
    let hide = {
        let mut g = crate::base::lock(&DL_STATUS);
        let prev_finished = g.as_ref().is_some_and(|s| s.finished);
        let hide = should_hide_window(&body, prev_finished, settings::download_done_hide_window());
        *g = Some(DlStatus {
            snap: body,
            ts: crate::base::now_ms(),
            finished,
        });
        hide
    };
    if hide {
        crate::desktop::hide_via_proxy();
    }
}

/// 读取总进度，终态超过 15s 视为空闲。
async fn api_download_status() -> Response {
    let snap = crate::base::lock(&DL_STATUS)
        .as_ref()
        .map(|s| (s.snap.clone(), s.ts, s.finished));
    let Some((mut v, ts, finished)) = snap else {
        return write_json(&serde_json::json!({"running": false}));
    };
    v["updated"] = serde_json::json!(ts);
    if finished && crate::base::now_ms().saturating_sub(ts) > 15_000 {
        return write_json(&serde_json::json!({"running": false}));
    }
    write_json(&v)
}

async fn api_github_pac(
    State(st): State<Arc<App>>,
    axum::Json(body): axum::Json<OnBody>,
) -> Response {
    if let Err(e) = settings::set_github_pac(body.on) {
        return err_json(e);
    }
    if crate::server::running() {
        match settings::ensure_system_proxy() {
            Ok(note) => st.logs.log(&format!("系统代理: {note}")),
            Err(e) => st.logs.log(&format!("系统代理应用失败: {e}")),
        }
    } else {
        settings::remove_system_proxy();
    }
    st.logs.log(&format!(
        "分流接管已{}, {}",
        if body.on { "开启" } else { "关闭" },
        if crate::server::running() {
            "系统代理已同步"
        } else {
            "代理未运行, 未接管"
        }
    ));
    ok_json()
}

/// git 加速开关：开=注入 git 代理与 CA,关=还原；与分流开关相互独立。
async fn api_git_accel(
    State(st): State<Arc<App>>,
    axum::Json(body): axum::Json<OnBody>,
) -> Response {
    if let Err(e) = settings::set_git_accel(body.on) {
        return err_json(e);
    }
    if body.on {
        if crate::server::running() {
            let note = settings::ensure_git_proxy();
            st.logs.log(&format!("git 加速: {note}"));
        } else {
            st.logs
                .log("git 加速: 已开启, 代理未运行, 下次启动自动注入");
        }
    } else {
        let note = settings::remove_git_proxy();
        st.logs.log(&format!("git 加速: {note}"));
    }
    ok_json()
}
