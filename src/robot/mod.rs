//! 通道搭建机器人：拨号调度与 h2 握手；只产出新连接，不碰通道池。

pub mod cursor;
pub mod hands;
pub mod h2client;
pub mod probe;
pub mod resolve;
pub mod route;
pub mod route_store;

pub use cursor::{clear_cursors, cursor_clear, cursor_note};
pub(crate) use cursor::{cursor_commit, cursor_for, serial_install};
#[cfg(test)]
pub(crate) use cursor::cursor_of;

/// 该 IP 不可信：清该 host 游标并把它延迟清零沉底。
pub fn mark_ip_bad(host: &str, ip: &str) {
    cursor_clear(host);
    route::set_latency(ip, 0);
}

use crate::robot::h2client::H2ConnHandle;
use crate::settings;
use crate::base::{lock, LogFn};
use hands::Dialed;
use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};


/// 候选全被其他 host 认领，调用方稍后重查。
pub const ERR_ALL_CLAIMED: &str = "建连候选全被其他 host 认领";

// 公共拨号簿记：认领。

/// 同一 IP 全进程至多一条拨号腿，跨 host 去重。
static DIAL_CLAIMS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// 拨号认领守卫，析构时自动释放 IP。
pub(crate) struct DialClaim {
    ip: String,
}
impl Drop for DialClaim {
    fn drop(&mut self) {
        lock(&DIAL_CLAIMS).remove(&self.ip);
    }
}

/// 认领 IP，已被占用返回 None。
pub(crate) fn claim_dial(ip: &str) -> Option<DialClaim> {
    if !lock(&DIAL_CLAIMS).insert(ip.to_string()) {
        return None;
    }
    Some(DialClaim { ip: ip.to_string() })
}

/* ---------- 串发制度（圈式：游标起步逐个试） ---------- */

/// 候选按延迟升序排列，未测垫底。
fn dial_order(circle: &[route::NodeIp]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..circle.len()).collect();
    order.sort_by_key(|&i| {
        let l = circle[i].latency;
        (if l == 0 { u64::MAX } else { l }, i)
    });
    order
}

/// 串发请求描述：拨哪个 host、怎么拨。
pub struct DialSkip<'a> {
    pub host: &'a str,
    pub tls_handshake: bool,
}

/// 串发日志限速：每 host 每 60s 最多 12 行。
fn serial_try_allowed(host: &str) -> bool {
    static Q: LazyLock<Mutex<HashMap<String, (u32, Instant)>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut map = lock(&Q);
    if map.len() >= 256 {
        map.clear();
    }
    let now = Instant::now();
    let e = map.entry(host.to_string()).or_insert((0, now));
    if e.1.elapsed() >= Duration::from_secs(60) {
        *e = (0, now);
    }
    if e.0 >= 12 {
        return false;
    }
    e.0 += 1;
    true
}

/// 错误文案截断至 60 字符。
fn brief_err(msg: &str) -> String {
    let s = msg.trim();
    if s.chars().count() <= 60 {
        s.to_string()
    } else {
        format!("{}…", s.chars().take(60).collect::<String>())
    }
}

/// 串发腿共用流程：认领、按需 ECH 拨号、释放。
async fn try_leg(
    ip: &str,
    host: &str,
    tls_handshake: bool,
    ech: Option<&str>,
) -> Option<(Result<Dialed, std::io::Error>, Duration)> {
    use hands::{dial_one, dial_one_ech};
    // 认领守卫跨 await 持有，取消或 abort 自动释放。
    let _claim = if tls_handshake {
        match claim_dial(ip) {
            Some(c) => Some(c),
            None => return None,
        }
    } else {
        None
    };
    let t0 = Instant::now();
    let result = match (tls_handshake, ech) {
        (true, Some(ech_name)) => dial_one_ech(ip, host, ech_name).await,
        _ => dial_one(ip, tls_handshake).await,
    };
    Some((result, t0.elapsed()))
}

/// 游标 IP 在当前候选表里声明的 ECH 名，没有或已不在表内返回 None。
fn cursor_ech(host: &str, ip: &str) -> Option<String> {
    route::dial_targets(host)
        .and_then(|ts| ts.iter().find(|p| p.ip == ip).and_then(|p| p.ech.clone()))
}

/// 两段式建通道：先试游标 IP，失败再按延迟串发候选。
pub async fn serial_dial_skip(
    req: DialSkip<'_>,
    log: Option<&LogFn>,
) -> Result<(Dialed, String), String> {
    let DialSkip {
        host,
        tls_handshake,
    } = req;
    let Some(row) = route::route_for(host) else {
        return Err(format!("域名不在路由表({host})"));
    };
    let key = row.key.clone();
    // 内容域不记游标。
    let track = !row.content;

    // 第一段：只拨游标 IP，ECH 按候选表取（ECH 节点无 SNI 必被拒）。
    if track {
        if let Some(cursor_ip) = cursor_for(&key) {
            let ech = cursor_ech(host, &cursor_ip);
            if let Some((result, dt)) =
                try_leg(&cursor_ip, host, tls_handshake, ech.as_deref()).await
            {
                match result {
                    Ok(conn) => {
                        return Ok((conn, cursor_ip)); // 成功：保留游标，直接交付
                    }
                    Err(e) => {
                        if let Some(log) = log {
                            if serial_try_allowed(host) {
                                log(&format!(
                                    "[串发] {host} 游标 {cursor_ip} 失败({}) {}ms, 作废转候选串发",
                                    brief_err(&e.to_string()),
                                    dt.as_millis()
                                ));
                            }
                        }
                        // 游标失败则清游标并沉底延迟，转入第二段。
                        mark_ip_bad(host, &cursor_ip);
                    }
                }
            }
        }
    }

    // 第二段：按延迟从低到高串发候选。
    let circle = route::dial_targets(host).unwrap_or_default();
    if circle.is_empty() {
        return Err(format!("路由 [{key}] 没有可用候选 IP({host})"));
    }
    let order = dial_order(&circle);

    let mut last_err: Option<String> = None;
    let mut tried = 0usize;
    for &ci in order.iter() {
        let p = &circle[ci];
        // ECH 候选走双信封拨号。
        let Some((result, dt)) = try_leg(&p.ip, host, tls_handshake, p.ech.as_deref()).await
        else {
            continue;
        };
        tried += 1;
        // 失败才记录限速日志。
        if let (Some(log), Err(e)) = (log, &result) {
            if serial_try_allowed(host) {
                log(&format!(
                    "[串发] {host} 试 {} 失败({}) {}ms [{tried}/{}]",
                    p.ip,
                    brief_err(&e.to_string()),
                    dt.as_millis(),
                    order.len()
                ));
            }
        }
        match result {
            Ok(conn) => {
                // 成功则驻留游标并落盘 settings.last_ip。
                if track {
                    let snap = cursor_commit(&key, &p.ip);
                    settings::set_last_ips(snap);
                }
                return Ok((conn, p.ip.clone()));
            }
            Err(e) => {
                last_err = Some(e.to_string());
                continue;
            }
        }
    }

    if tried == 0 {
        // 没有腿可拨说明候选全被认领。
        return Err(ERR_ALL_CLAIMED.to_string());
    }
    // 全部失败时如实报错。
    if let Some(log) = log {
        log(&format!(
            "[串发] {host} [{key}] 全灭({tried} 试, 累计 {:?})",
            last_err.as_deref().unwrap_or("未知")
        ));
    }
    Err(format!(
        "直连串发全灭: {}",
        last_err.as_deref().unwrap_or("未知")
    ))
}

/// 内容域 TCP 竞速：候选并发拨号，首通胜出（select_ok 自动取消败者）。
pub async fn tcp_race_connect(host: &str) -> Result<(Dialed, String), String> {
    use futures_util::future::select_ok;
    use hands::dial_one;
    let cands = route::dial_targets(host).unwrap_or_default();
    if cands.is_empty() {
        return Err(format!("{host} 没有可用候选 IP, 走兜底"));
    }
    let legs = cands.into_iter().map(|node| {
        let ip = node.ip;
        Box::pin(async move {
            let won = dial_one(&ip, false)
                .await
                .map_err(|e| format!("{ip} 拨号失败({e})"))?;
            Ok::<_, String>((won, ip))
        })
    });
    select_ok(legs)
        .await
        .map(|(won, _)| won)
        .map_err(|e| format!("{host} TCP 竞速全败: {e}"))
}

/* ---------- h2 通道诞生 ---------- */

/// 新建 h2 通道的成品：已握手，未入池、未起看护。
pub(crate) struct DialedConn {
    pub(crate) ip: String,
    /// 可服务的 host 名单（表内域名带节点声明的全部 host）。
    pub(crate) hosts: Vec<String>,
    pub(crate) session: bool,
    pub(crate) send: h2::client::SendRequest<bytes::Bytes>,
    pub(crate) conn: crate::robot::h2client::H2Conn,
}

/// 完成 h2 握手，产出新连接（看护与入账由调用方负责）。
async fn h2_from_dialed(host: &str, conn_io: Dialed, ip: &str) -> Result<DialedConn, String> {
    let (send, conn) = crate::robot::h2client::h2_handshake(conn_io, host).await?;
    let session = !route::is_content(host);
    // 表内域名带节点声明的全部 host，表外只有当前 host。
    let hosts = if route::route_for(host).is_some() {
        route::hosts_of_ip(ip).unwrap_or_else(|| vec![host.to_string()])
    } else {
        vec![host.to_string()]
    };
    Ok(DialedConn {
        ip: ip.to_string(),
        hosts,
        session,
        send,
        conn,
    })
}

/* ---------- h2 建连：单腿串发与多路竞速 ---------- */

/// 单通道拨号，产出新连接（不入池）。
async fn h2_dial(host: &str, log: &LogFn) -> Result<DialedConn, String> {
    let t_dial = std::time::Instant::now();
    let (conn_io, ip) = serial_dial_skip(
        DialSkip {
            host,
            tls_handshake: true,
        },
        Some(log),
    )
    .await?;
    let dial_ms = t_dial.elapsed().as_millis();
    let dc = h2_from_dialed(host, conn_io, &ip).await?;
    // ECH 腿按实际候选打标。
    let via_ech = cursor_ech(host, &ip).is_some();
    (log)(&format!(
        "[建连] {host} <- {ip} {}拨{dial_ms}ms",
        if via_ech { "(ECH 双信封) " } else { "" }
    ));
    Ok(dc)
}

/// 竞速腿携带实测拨号耗时。
struct RaceLeg {
    dial_ms: u64,
    dc: DialedConn,
}

/// 竞速总时限 8s。
const RACE_WINDOW_SECS: u64 = 8;

/// 内容域竞速：每 IP 一腿并发，首胜即收（未决腿随丢弃即时取消）。
/// 竞速窗口固定 8s。
async fn race_build(host: &str, log: &LogFn) -> Result<DialedConn, String> {
    use hands::dial_one;
    let cands = route::dial_targets(host).unwrap_or_default();
    if cands.len() < 2 {
        // 候选不足两条时退回串发。
        return h2_dial(host, log).await;
    }
    // 每腿自带认领守卫，取消或结束自动释放；不开任务，取消即中断拨号。
    type Leg =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<RaceLeg, String>> + Send>>;
    let mut started = 0usize;
    let mut legs: Vec<Leg> = Vec::new();
    for node in cands {
        let Some(claim) = claim_dial(&node.ip) else {
            continue;
        };
        started += 1;
        let host2 = host.to_string();
        legs.push(Box::pin(async move {
            let _claim = claim;
            let t0 = Instant::now();
            let conn = dial_one(&node.ip, true)
                .await
                .map_err(|e| format!("{} 拨号失败({e})", node.ip))?;
            let dial_ms = t0.elapsed().as_millis() as u64;
            let dc = h2_from_dialed(&host2, conn, &node.ip)
                .await
                .map_err(|e| format!("{} h2 失败({e})", node.ip))?;
            Ok(RaceLeg { dial_ms, dc })
        }));
    }
    if legs.is_empty() {
        // 没有腿可拨说明候选全被认领。
        return Err(ERR_ALL_CLAIMED.to_string());
    }
    // 首胜即收，全灭或超窗结束。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(RACE_WINDOW_SECS);
    match tokio::time::timeout_at(deadline, futures_util::future::select_ok(legs)).await {
        Ok(Ok((leg, losers))) => {
            // 落败腿随丢弃断开：连接未入池，丢掉即关。
            drop(losers);
            (log)(&format!(
                "[建连] {host} 竞速首胜 {} 拨{}ms({} 路试)",
                leg.dc.ip, leg.dial_ms, started
            ));
            Ok(leg.dc)
        }
        // 全灭：select_ok 返回最后一个错误。
        Ok(Err(e)) => Err(e),
        Err(_) => Err(format!("{host} 竞速超窗({RACE_WINDOW_SECS}s)")),
    }
}

/// 下载器来源拨号入口：表外标记直走系统 DNS，其余按表内域名拨号；不入公共池。
pub(crate) async fn dial_source(
    host: &str,
    log: &LogFn,
    off_table: bool,
) -> Result<H2ConnHandle, String> {
    let dc = if off_table {
        dial_off_table(host).await?
    } else {
        build(host, log)
            .await
            .map_err(|e| format!("直连建连({host}): {e}"))?
    };
    Ok(unpooled_conn(dc, log))
}

/// 表外镜像域名：系统 DNS 解析、SNI TLS、h2 握手。
async fn dial_off_table(host: &str) -> Result<DialedConn, String> {
    let tls = hands::dial_host(host)
        .await
        .map_err(|e| format!("镜像 TLS 握手失败({host}): {e}"))?;
    let (send, conn) = crate::robot::h2client::h2_handshake(tls, host).await?;
    Ok(DialedConn {
        ip: host.to_string(),
        hosts: vec![host.to_string()],
        session: false,
        send,
        conn,
    })
}

/// 不入池的通道：建句柄并起纯看护，连接结束即弃。
fn unpooled_conn(dc: DialedConn, log: &LogFn) -> H2ConnHandle {
    let ip = dc.ip.clone();
    let up = H2ConnHandle::new(dc.ip, dc.hosts, dc.send);
    let session = dc.session;
    let log = log.clone();
    crate::robot::h2client::spawn_h2_driver(dc.conn, up.close.clone(), move |why| {
        if session {
            log(&format!("[会话通道] 未入池 {ip} 断开({why})"));
        }
    });
    up
}

/// 拨号建连：产出新连接，不查池不入池。
async fn build(host: &str, log: &LogFn) -> Result<DialedConn, String> {
    let targets =
        route::dial_targets(host).ok_or_else(|| format!("域名不在路由表({host})"))?;
    if targets.is_empty() {
        return Err(format!("{host} 表内没有可用候选 IP"));
    }
    // 内容域走竞速。
    if route::is_content(host) {
        return race_build(host, log).await;
    }
    // 串发建连，同 IP 全局仅一条腿。
    let host = host.to_string();
    let log2 = log.clone();
    let handle = tokio::spawn(async move { h2_dial(&host, &log2).await });
    handle
        .await
        .map_err(|e| format!("串发任务异常: {e}"))?
}

/// 供通道池调用的拨号入口：候选全被其他 host 认领时原地等 50ms 重查。
pub(crate) async fn dial_channel(host: &str, log: &LogFn) -> Result<DialedConn, String> {
    loop {
        match build(host, log).await {
            Err(e) if e == ERR_ALL_CLAIMED => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            r => return r,
        }
    }
}

#[cfg(test)]
#[path = "../tests/robot/mod.rs"]
mod tests;
