//! 总机：URL 级分诊单点，进门判一次即分流——下载转交/缓存门/直连（缓存分诊在 cache::get）。
use super::super::upstream::{self, empty_body, BoxBody, REQUEST_BUDGET};
use super::{cache, gh_defuse, mitm_unavailable, path_of, quiet, UpstreamInfo};
use crate::pool;
use crate::util::LogFn;
use bytes::Bytes;
use http::{Method, StatusCode};
use std::sync::Arc;
use std::time::Duration;

/// 通用分片门：GET 且不带 Range（续传要的是分段语义，不参与整包拼装，落直连）；route_of 与测试共用这一判据，杜绝门控漂移。
fn shard_gate_open(method: &Method, headers: &http::HeaderMap) -> bool {
    method == Method::GET && !headers.contains_key("range")
}

/// 一条已分诊请求的公共行李：分诊后的机构层共享只读上下文（进出请求、host/path、上游信息、重放体）。
#[derive(Clone, Copy)]
pub(super) struct Ctx<'a> {
    pub log: &'a LogFn,
    pub req: &'a hyper::Request<hyper::body::Incoming>,
    pub out: &'a hyper::Request<BoxBody>,
    pub host: &'a str,
    pub path: &'a str,
    pub info: &'a UpstreamInfo,
    pub replay: &'a Option<Bytes>,
}

/// 总机直接把浏览器侧的 no-store 写到位：缓存分诊命中的响应让浏览器每次回代理取，代理自身不读响应 no-store。
pub(super) fn set_browser_no_store(resp: &mut axum::response::Response<BoxBody>) {
    resp.headers_mut().insert(
        http::header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
}

/// 全路由分诊：查一次静态表即定去向，命中哪支由哪支负责到底；缓存/分片各要求过对应门，任一不满足落直连。
/// Ok = (响应, 真路由名)，包装交调用方；Err = 最终应答。
pub(super) async fn dispatch(
    ctx: &Ctx<'_>,
) -> Result<
    (axum::response::Response<BoxBody>, &'static str),
    axum::response::Response<BoxBody>,
> {
    let Ctx { log, req, host, path, .. } = *ctx;
    use crate::server::mitm::intent::{intent_of, Intent};
    match intent_of(host, path) {
        // 近路零：前端遥测吞掉，直接 204（体已被缓冲读干，无需排干）。
        Some(Intent::Intercept) => {
            let resp = hyper::Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(empty_body())
                .unwrap();
            Ok((resp, "telemetry"))
        }
        // 浏览器下载交内置下载器：递原始 (host, path_and_query)，由下载器拼 URL、展开镜像。
        Some(Intent::Download) if shard_gate_open(req.method(), req.headers()) => {
            let full = format!("https://{host}{path}");
            match super::download::start(full, true, log.clone()) {
                Ok(()) => {
                    (log)(&format!("[下载器] 已接手: {host}{path}"));
                    let resp = hyper::Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .body(empty_body())
                        .unwrap();
                    Ok((resp, "download"))
                }
                Err(e) => {
                    (log)(&format!("[下载器] {e}: {host}{path}"));
                    Err(super::mitm_unavailable(req, host, &e))
                }
            }
        }
        // 缓存机构：命中即由它负责；未命中走直连——两者共用通道池，同一条腿，不属跨机构串联。
        Some(Intent::Cache) if cache::gate_open(req.method(), req.headers()) => {
            match cache::get(ctx).await {
                Some(Ok((mut resp, route))) => {
                    set_browser_no_store(&mut resp);
                    Ok((resp, route))
                }
                Some(Err(bail)) => Err(bail),
                // 缓存未命中：借直连腿自取（cache::get 无随请求行时），直连腿不重复走；响应直接写浏览器侧 no-store。
                None => {
                    let resp = direct_full(ctx).await;
                    resp.map(|mut r| {
                        set_browser_no_store(&mut r);
                        (r, "direct")
                    })
                }
            }
        }
        // 通用分片：直接调分片拉取器整包交付——不查库存、不登记、不落盘；不写 no-store，浏览器按上游策略缓存。
        Some(Intent::Shard) if shard_gate_open(req.method(), req.headers()) => {
            super::fetch::deliver(log, req, host, path).await
        }
        // 表未命中或门未过：总机直连（get_direct + 风控页重试 + 兜底页）。
        _ => {
            let resp = direct_full(ctx).await;
            resp.map(|r| (r, "direct"))
        }
    }
}

/// 直连腿全套：get_direct + 风控页 gh_defuse 重试 + 兜底页；与缓存门随请求行共用同一条腿。
pub(super) async fn direct_full(ctx: &Ctx<'_>) -> Result<
    axum::response::Response<BoxBody>,
    axum::response::Response<BoxBody>,
> {
    let Ctx {
        log,
        req,
        out: out_body,
        host,
        path,
        info,
        replay,
    } = *ctx;
    let mut resp = match get_direct(log, out_body, host, info, replay).await {
        Ok(r) => r,
        Err(e) => {
            (log)(&format!("[MITM] {host}{path} 上游失败: {e}"));
            // 受管域全在表内，系统 DNS 解不出新信息还可能给污染 IP——不问 DNS，直接兜底页。
            return Err(mitm_unavailable(
                req,
                host,
                "直连不可用, 疑似封锁窗口期, 代理正在按表自动重试。",
            ));
        }
    };
    // 风控页：GET/HEAD 的 4xx/5xx 先试 gh_defuse 重放。
    if matches!(out_body.method(), &Method::GET | &Method::HEAD)
        && (host == "github.com" || host == "api.github.com")
        && resp.status().as_u16() >= 400
    {
        match gh_defuse(log, host, info, out_body, replay).await {
            Ok(r) => resp = r,
            Err(e) => {
                (log)(&format!("[MITM] {host}{path} 风控页重试也失败: {e}"));
                return Err(mitm_unavailable(
                    req,
                    host,
                    "全部边缘均返回风控拦截页, 代理正在按表自动重试。",
                ));
            }
        }
    }
    Ok(resp)
}

const SESSION_REQUEST_BUDGET: Duration = Duration::from_millis(2500); // 会话域响应头预算

/// 响应头预算按 host 分类：静态/其他 2s，会话域 2.5s。
fn request_budget(host: &str) -> Duration {
    if !crate::robot::route::is_content(host) {
        SESSION_REQUEST_BUDGET
    } else {
        REQUEST_BUDGET
    }
}

/// 直连腿：发请求与记账；复用失败与新通道首流失败各给一次重试（失败 IP 记账暂缓），全败才认输。
pub(super) async fn get_direct(
    log: &LogFn,
    out: &hyper::Request<BoxBody>,
    host: &str,
    info: &UpstreamInfo,
    body: &Option<Bytes>,
) -> Result<hyper::Response<BoxBody>, String> {
    let path = path_of(out.uri());
    let budget = request_budget(host);
    let (mut up, mut fresh) = pool::get_or_build(host, log).await?;
    let mut retried = false;
    let mut fresh_retried = false;
    loop {
        // 开流：字节由 hyper 直接搬运；预算超时报 ERR_BUDGET_TIMEOUT。
        let t0 = std::time::Instant::now();
        let sent = tokio::time::timeout(budget, upstream::h2_send(&up, out, body))
            .await
            .map_err(|_| upstream::ERR_BUDGET_TIMEOUT.to_string())
            .and_then(|r| r.map(|resp| (resp, t0.elapsed().as_millis() as u64)));
        match sent {
            Ok((resp, ms)) => {
                let id = up.id;
                let ip = up.ip.clone();
                // 421：该 IP 不服务此域名，拆通道 + 作废游标 + 延迟沉底，换下一条。
                if resp.status() == StatusCode::MISDIRECTED_REQUEST {
                    pool::note_failure(host, &ip, Some(id)).await;
                    (log)(&format!("[MITM] {host} <- {ip} 被拒(421), 作废换下一条"));
                    if retried {
                        return Err("421 边缘连续拒绝".to_string());
                    }
                    retried = true;
                    (up, fresh) = pool::get_or_build(host, log).await?;
                    continue;
                }
                // 顺便观察压缩能力：读本次实际发出的 accept-encoding 与上游回的 content-encoding，只在全发(未知)首次拿到结论时记表；已有结论不覆盖。失败响应(421/风控)不观察。
                if resp.status().is_success() {
                    let sent = out
                        .headers()
                        .get("accept-encoding")
                        .and_then(|v| v.to_str().ok());
                    upstream::observe(host, sent, resp.headers(), log);
                }
                *info.lock().unwrap() = (ip.clone(), id);
                // 成功只清短冷却，洗不掉风控冷却。
                pool::cursor_note(host, &ip);
                if fresh {
                    (log)(&format!("[上游] {host}{path} 新连接 {ip}, {ms}ms"));
                } else {
                    quiet::note_reuse(log, host, &ip, ms);
                }
                return Ok(meter_body(log, host, &ip, resp));
            }
            Err(e) => {
                // 通道失败：统一三清（摘通道 + 清游标 + 延迟沉底），复用/新拨一致。
                pool::note_failure(host, &up.ip, Some(up.id)).await;
                if fresh {
                    (log)(&format!(
                        "[MITM] {host} 新连接 {} 失败({e}), 换一条重试",
                        up.ip
                    ));
                } else {
                    quiet::note_reuse_failure(log, host, &up.ip, &e, budget);
                }
                let quota_left = if fresh { !fresh_retried } else { !retried };
                if !quota_left {
                    return Err(e);
                }
                if fresh {
                    fresh_retried = true;
                } else {
                    retried = true;
                }
                (up, fresh) = pool::get_or_build(host, log).await?;
            }
        }
    }
}

/// 纯头响应判定：204/304/Content-Length: 0 没有数据阶段，不参与首字节等待与黑洞判定。
fn no_body_expected(resp: &hyper::Response<BoxBody>) -> bool {
    matches!(
        resp.status(),
        http::StatusCode::NO_CONTENT | http::StatusCode::NOT_MODIFIED
    ) || resp
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        == Some("0")
}

/// 响应体计量 + 黑洞看门狗：头后 30s 无数据即记日志判黑；只标记不杀在途请求。
fn meter_body(
    log: &LogFn,
    host: &str,
    ip: &str,
    resp: hyper::Response<BoxBody>,
) -> hyper::Response<BoxBody> {
    struct WatchInner {
        log: LogFn,
        host: String,
        ip: String,
        /// 数据窗起点 = 第一个数据字节到达时刻。
        first_frame: std::sync::Mutex<Option<std::time::Instant>>,
    }
    impl WatchInner {
        fn on_frame(&self) {
            let mut g = self.first_frame.lock().unwrap();
            if g.is_none() {
                *g = Some(std::time::Instant::now());
            }
        }
    }
    let no_body = no_body_expected(&resp);
    let (parts, body) = resp.into_parts();
    let inner = Arc::new(WatchInner {
        log: log.clone(),
        host: host.to_string(),
        ip: ip.to_string(),
        first_frame: std::sync::Mutex::new(None),
    });
    // 持 Weak，体结束静默退出。
    if !no_body {
        let w = Arc::downgrade(&inner);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(
                crate::config::BLACKHOLE_FIRST_BYTE_MS,
            ))
            .await;
            // Weak 升级失败 = body 已正常结束。
            let Some(w) = w.upgrade() else {
                return;
            };
            if w.first_frame.lock().unwrap().is_some() {
                return; // 数据来了，非黑洞。
            }
            (w.log)(&format!(
                "[黑洞] {} {} 响应头后 {}ms 零数据",
                w.host,
                w.ip,
                crate::config::BLACKHOLE_FIRST_BYTE_MS
            ));
        });
    }
    // 闭包持有 inner，生命周期跟 body 走。
    let body = http_body_util::BodyExt::map_frame(body, move |frame| {
        if frame.data_ref().is_some() {
            inner.on_frame();
        }
        frame
    });
    hyper::Response::from_parts(parts, BoxBody::new(body))
}

#[cfg(test)]
#[path = "../../tests/server/mitm/switchboard.rs"]
mod switchboard_tests;
