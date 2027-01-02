//! 总机：URL 级分诊入口，分流下载、缓存或直连；只读请求包。

use super::packet::Packet;
use super::super::upstream::{self, REQUEST_BUDGET};
use crate::robot::h2client::{self, empty_body, BoxBody};
use super::{cache, gh_defuse, mitm_unavailable};
use http::{Method, StatusCode};
use std::time::Duration;

/// 通用分片门：仅 GET 且不带 Range。
fn shard_gate_open(method: &Method, headers: &http::HeaderMap) -> bool {
    method == Method::GET && !headers.contains_key("range")
}

/// 全路由分诊：任一机构门未过则落直连。
pub(super) async fn dispatch(
    packet: &Packet<'_>,
) -> Result<
    (axum::response::Response<BoxBody>, &'static str),
    axum::response::Response<BoxBody>,
> {
    use crate::server::mitm::intent::{intent_of, Intent};
    let host = &packet.host;
    let path = &packet.path;
    let log = packet.log;
    let method = packet.out.method();
    let headers = packet.out.headers();
    match intent_of(host, path) {
        // 前端遥测直接返回 204。
        Some(Intent::Intercept) => {
            let resp = hyper::Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(empty_body())
                .unwrap();
            Ok((resp, "telemetry"))
        }
        // 浏览器下载转交内置下载器。
        Some(Intent::Download) if shard_gate_open(method, headers) => {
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
                    Err(mitm_unavailable(method, host, &e))
                }
            }
        }
        // 缓存机构负责命中或拉取交付。
        Some(Intent::Cache) if cache::gate_open(method, headers) => cache::handle(packet).await,
        // 通用分片直接整包拉取交付。
        Some(Intent::Shard) if shard_gate_open(method, headers) => {
            super::fetch::deliver(packet).await
        }
        // 未命中或门未过时走直连腿。
        _ => {
            let resp = direct_full(packet).await;
            resp.map(|r| (r, "direct"))
        }
    }
}

/// 直连腿：get_direct、风控重试与兜底页。
pub(super) async fn direct_full(
    packet: &Packet<'_>,
) -> Result<
    axum::response::Response<BoxBody>,
    axum::response::Response<BoxBody>,
> {
    let host = &packet.host;
    let path = &packet.path;
    let log = packet.log;
    let method = packet.out.method();
    let mut resp = match get_direct(packet).await {
        Ok(r) => r,
        Err(e) => {
            (log)(&format!("[MITM] {host}{path} 上游失败: {e}"));
            // 受管域不在表内时直接返回兜底页，不查 DNS。
            return Err(mitm_unavailable(
                method,
                host,
                "直连不可用, 疑似封锁窗口期, 代理正在按表自动重试。",
            ));
        }
    };
    // GET/HEAD 的 4xx/5xx 先尝试风控重放。
    if matches!(method, &Method::GET | &Method::HEAD)
        && (host == "github.com" || host == "api.github.com")
        && resp.status().as_u16() >= 400
    {
        match gh_defuse(packet).await {
            Ok(r) => resp = r,
            Err(e) => {
                (log)(&format!("[MITM] {host}{path} 风控页重试也失败: {e}"));
                return Err(mitm_unavailable(
                    method,
                    host,
                    "全部边缘均返回风控拦截页, 代理正在按表自动重试。",
                ));
            }
        }
    }
    Ok(resp)
}

const SESSION_REQUEST_BUDGET: Duration = Duration::from_millis(2500); // 会话域响应头预算

/// 响应头预算：内容域 2s，会话域 2.5s。
fn request_budget(content: bool) -> Duration {
    if !content {
        SESSION_REQUEST_BUDGET
    } else {
        REQUEST_BUDGET
    }
}

/// 直连请求与记账，失败 IP 记账暂缓并重试一次。
pub(super) async fn get_direct(
    packet: &Packet<'_>,
) -> Result<hyper::Response<BoxBody>, String> {
    let log = packet.log;
    let host = &packet.host;
    let out = &packet.out;
    let info = &packet.info;
    let replay = &packet.replay;
    let budget = request_budget(packet.route.content);
    let (mut up, mut fresh) =
        crate::server::pool::get_or_build(host, &packet.route, log).await?;
    let mut retried = false;
    let mut fresh_retried = false;
    loop {
        // 字节由 hyper 搬运，超时报 ERR_BUDGET_TIMEOUT。
        let sent =
            tokio::time::timeout(budget, h2client::h2_send(&up, Some(&up.inflight), out, replay))
            .await
            .map_err(|_| upstream::ERR_BUDGET_TIMEOUT.to_string())
            .and_then(|r| r);
        match sent {
            Ok(resp) => {
                let id = up.id;
                let ip = up.ip.clone();
                // 421 时拆通道、清游标并沉底该 IP。
                if resp.status() == StatusCode::MISDIRECTED_REQUEST {
                    crate::server::pool::drop_h2_id(id);
                    crate::robot::mark_ip_bad(&packet.route, &ip);
                    (log)(&format!("[MITM] {host} <- {ip} 被拒(421), 作废换下一条"));
                    if retried {
                        return Err("421 边缘连续拒绝".to_string());
                    }
                    retried = true;
                    (up, fresh) =
                        crate::server::pool::get_or_build(host, &packet.route, log).await?;
                    continue;
                }
                // 首次得知压缩能力时记表，已有结论不覆盖，失败响应不观察。
                if resp.status().is_success() {
                    let sent = out
                        .headers()
                        .get("accept-encoding")
                        .and_then(|v| v.to_str().ok());
                    crate::server::encoding::observe(host, sent, resp.headers(), log);
                }
                *info.lock().unwrap() = (ip.clone(), id);
                // 成功则把该 IP 记为串发游标（内容域不记）。
                crate::robot::cursor_note(&packet.route, &ip);
                return Ok(resp);
            }
            Err(e) => {
                // 通道失败统一摘通道、清游标并沉底延迟。
                crate::server::pool::drop_h2_id(up.id);
                crate::robot::mark_ip_bad(&packet.route, &up.ip);
                if fresh {
                    (log)(&format!(
                        "[MITM] {host} 新连接 {} 失败({e}), 换一条重试",
                        up.ip
                    ));
                } else {
                    let why = if e == upstream::ERR_BUDGET_TIMEOUT {
                        format!("响应超时({}s) 放弃复用", budget.as_secs())
                    } else {
                        format!("连接已断({e})")
                    };
                    (log)(&format!(
                        "[MITM] {host} 复用失败({why}), IP {}, 重新建连",
                        up.ip
                    ));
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
                (up, fresh) = crate::server::pool::get_or_build(host, &packet.route, log).await?;
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/server/mitm/switchboard.rs"]
mod switchboard_tests;
