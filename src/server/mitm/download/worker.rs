//! 来源机器人：拨号探路、跟跳、测算 ECT 并维护来源连接。
use super::channel::{
    StreamCtrl, content_range, disposition, disposition_name, has_content_encoding, header_str,
    is_redirect, location, open_range, resolve_location,
};
use super::coverage::Span;
use bytes::Bytes;
use crate::server::upstream::parse_content_range;
use crate::base::{lock, LogFn};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

const PROBE_LEN: u64 = 8192;

/// 常驻 h2 通道：固定绑定目标地址，跟跳后整体替换。
#[derive(Clone)]
pub struct MirrorConn {
    pub send: ::h2::client::SendRequest<bytes::Bytes>,
    /// 通道绑定的目标地址。
    pub url: String,
    // 关闭信号：看护任务收到即断开连接。
    close: Arc<tokio::sync::Notify>,
}

impl MirrorConn {
    /// 发关闭信号物理断开连接。
    pub fn close(&self) {
        self.close.notify_one();
    }
}

/// 解析 URL 的 host 和端口。
pub fn host_of(url: &str) -> Option<String> {
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return None;
    }
    Some(authority.to_string())
}

/// 判断域名是否在路由表内。
pub fn routed(host: &str) -> bool {
    crate::robot::route::dial_targets(host).is_some()
}

/// 按地址拨常驻通道：表内域名直连，其余按镜像域名拨。
pub async fn dial(url: String, log: &LogFn) -> Result<MirrorConn, String> {
    let host = host_of(&url).ok_or_else(|| format!("URL 无 host: {url}"))?;
    let host_only = host.split(':').next().unwrap_or(&host).to_string();
    if routed(&host_only) {
        let up = crate::robot::build(&host_only, log, false)
            .await
            .map_err(|e| format!("直连建连({host_only}): {e}"))?;
        return Ok(MirrorConn {
            send: up.send.clone(),
            url,
            close: up.close.clone(),
        });
    }
    let tls = crate::robot::hands::dial_host(&host_only, b"h2")
        .await
        .map_err(|e| format!("镜像 TLS 握手失败({host_only}): {e}"))?;
    // 复用生产连接池的 h2 握手配置。
    let (send, conn) = crate::robot::h2_handshake(tls, &host_only).await?;
    // 看护任务：连接结束或收到关闭信号即退出。
    let close = Arc::new(tokio::sync::Notify::new());
    {
        let close = close.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = conn => {}
                _ = close.notified() => {}
            }
        });
    }
    Ok(MirrorConn {
        send,
        url,
        close,
    })
}

pub struct Source {
    pub label: String,
    /// 探路起始地址。
    pub url: String,
    // 常驻通道：拨好后存入，跟跳时整体替换。
    conn: std::sync::RwLock<Option<MirrorConn>>,
    // 探路流把手，用于掐掉落选的探路流。
    probe: Mutex<Option<::h2::SendStream<Bytes>>>,
    pub points: Arc<Mutex<Vec<(u64, u64)>>>,
    streams: Arc<Mutex<Vec<Arc<StreamCtrl>>>>,
    closed: AtomicBool,
}

impl Source {
    pub fn new(label: String, url: String) -> Self {
        Self {
            label,
            url,
            conn: std::sync::RwLock::new(None),
            probe: Mutex::new(None),
            points: Arc::new(Mutex::new(Vec::new())),
            streams: Arc::new(Mutex::new(Vec::new())),
            closed: AtomicBool::new(false),
        }
    }

    /// 是否已拨通。
    pub fn dialed(&self) -> bool {
        self.conn
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// 常驻连接句柄。
    pub fn conn(&self) -> MirrorConn {
        self.conn
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .expect("来源未拨号却要开流")
            .clone()
    }

    fn set_conn(&self, c: Option<MirrorConn>) {
        let mut g = self.conn.write().unwrap_or_else(|e| e.into_inner());
        if self.closed.load(Ordering::SeqCst) {
            if let Some(c) = c {
                c.close();
            }
            return;
        }
        *g = c;
    }

    /// 关闭来源通道并记录日志。
    pub fn shutdown(&self, log: &LogFn) {
        self.closed.store(true, Ordering::SeqCst);
        let cur = self.conn.write().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(c) = cur {
            c.close();
            (log)(&format!("[下载器] {} 通道已关闭", self.label));
        }
    }

    /// 物理掐掉探路流。
    pub fn cut_probe(&self) {
        let send = lock(&self.probe).take();
        if let Some(mut s) = send {
            s.send_reset(::h2::Reason::CANCEL);
        }
    }

    pub fn add_stream(&self, ctrl: Arc<StreamCtrl>) {
        lock(&self.streams)
            .push(ctrl);
    }

    /// 掐掉除 keep 外的所有流，返回任务句柄。
    pub fn kill_streams(&self, keep: Option<&Arc<StreamCtrl>>) -> Vec<tokio::task::JoinHandle<()>> {
        let mut g = lock(&self.streams);
        let mut stopped = Vec::new();
        let mut i = 0;
        while i < g.len() {
            if keep.is_some_and(|k| Arc::ptr_eq(k, &g[i])) {
                i += 1;
            } else {
                let c = g.swap_remove(i);
                c.alive.store(false, Ordering::Relaxed);
                let send = lock(&c.send).take();
                if let Some(mut s) = send {
                    s.send_reset(::h2::Reason::CANCEL);
                }
                let task = lock(&c.task).take();
                if let Some(t) = task {
                    stopped.push(t);
                }
            }
        }
        stopped
    }
}

/// 探路上报：合法响应头到达即上报。
pub enum ProbeMsg {
    /// 206 响应头到达，等待首帧。
    Head,
    /// 200 响应头到达，直接交出流。
    Stream {
        idx: usize,
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
    /// 206 首帧到达。
    First {
        idx: usize,
        first: Bytes,
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
}

/// 探路分支结果。
pub enum Branch {
    /// 200 单源流式分支。
    Stream {
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
    /// 206 分片分支，首帧先到者胜出。
    First {
        first: Bytes,
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
}

/// 来源线程：拨号并探路，遇跳转最多跟 4 跳，合法响应交回结果通道。
pub async fn probe_task(idx: usize, s: Arc<Source>, tx: mpsc::Sender<ProbeMsg>, log: LogFn) {
    let conn = match dial(s.url.clone(), &log).await {
        Ok(c) => {
            (log)(&format!("[建连] {} ✅h2", s.label));
            c
        }
        Err(e) => return (log)(&format!("[建连] ❌ {e}")),
    };
    s.set_conn(Some(conn.clone()));
    // 比选已结束时不再发探路请求。
    if tx.is_closed() {
        return;
    }
    let mut conn = conn;
    let mut hops = 0usize;
    // 比选结束后落选探路静默退出。
    let note = |s: String| {
        if !tx.is_closed() {
            (log)(&s);
        }
    };
    let (parts, mut recv) = loop {
        let opened = open_range(
            &conn,
            &conn.url,
            0,
            PROBE_LEN - 1,
            Duration::from_secs(30),
            &s.probe,
        )
        .await;
        let (parts, recv) = match opened {
            Ok(r) => r,
            Err(e) => {
                note(format!("[探路] {} ❌ {e}", s.label));
                return;
            }
        };
        // 比选已结束则自行掐掉本流。
        if tx.is_closed() {
            s.cut_probe();
            return;
        }
        if !is_redirect(&parts) {
            break (parts, recv);
        }
        // 跳转：掐流并关通道，按新地址重拨，最多 4 跳。
        let status = parts.status.as_u16();
        let Some(loc) = location(&parts) else {
            note(format!("[探路] {} ❌ status={status} 跳转缺 Location", s.label));
            s.cut_probe();
            return;
        };
        let next = resolve_location(&conn.url, loc);
        drop(recv);
        // 物理掐断旧通道并清空来源槽。
        s.cut_probe();
        conn.close();
        s.set_conn(None);
        if tx.is_closed() {
            return;
        }
        hops += 1;
        if hops > 4 {
            return (log)(&format!("[探路] {} ❌ 跳转超过 4 跳", s.label));
        }
        (log)(&format!(
            "[探路] {} 第 {hops} 跳 → {}",
            s.label,
            host_of(&next).as_deref().unwrap_or("?")
        ));
        // 按新地址拨通道并整体替换。
        conn = match dial(next, &log).await {
            Ok(c) => c,
            Err(e) => return (log)(&format!("[建连] ❌ {e}")),
        };
        s.set_conn(Some(conn.clone()));
    };
    let status = parts.status.as_u16();
    // 只认 200 非网页/JSON 和起点为 0 的 206。
    let ct = header_str(&parts, &http::header::CONTENT_TYPE).to_ascii_lowercase();
    let bad = if status != 200 && status != 206 {
        format!("status={status} 不是 200/206")
    } else if ct.contains("text/html") || ct.contains("json") {
        format!("status={status} 回的是网页/JSON({ct}), 不是文件")
    } else if has_content_encoding(&parts) {
        // 请求 identity 却返回压缩体，说明首包不是文件本体。
        format!("status={status} 带 Content-Encoding, 请求的是 identity")
    } else if status == 206
        && parse_content_range(content_range(&parts))
            .map(|(a, _, _)| a != 0)
            .unwrap_or(true)
    {
        format!("206 起点不是 0: {}", content_range(&parts))
    } else {
        String::new()
    };
    if !bad.is_empty() {
        note(format!("[探路] {} ❌ {bad}", s.label));
        return;
    }
    let total = if status == 206 {
        parse_content_range(content_range(&parts)).and_then(|(_, _, t)| t)
    } else {
        parts
            .headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
    };
    let name = disposition_name(disposition(&parts));
    if status == 200 {
        // 不支持分片，直接交出流。
        let _ = tx
            .send(ProbeMsg::Stream { idx, total, name, recv })
            .await;
        return;
    }
    if tx.send(ProbeMsg::Head).await.is_err() {
        return;
    }
    let first = match tokio::time::timeout(Duration::from_secs(12), recv.data()).await {
        Ok(Some(Ok(b))) => b,
        Ok(Some(Err(e))) => {
            note(format!("[探路] {} ❌ status={status} 读首帧: {e}", s.label));
            return;
        }
        Ok(None) => {
            note(format!(
                "[探路] {} ❌ status={status} 没有数据帧流就结束了",
                s.label
            ));
            return;
        }
        Err(_) => {
            note(format!("[探路] {} ❌ status={status} 等首帧 12s 超时", s.label));
            return;
        }
    };
    let _ = recv.flow_control().release_capacity(first.len());
    let _ = tx
        .send(ProbeMsg::First {
            idx,
            first,
            total,
            name,
            recv,
        })
        .await;
}

/// 时间轴的 ECT：回归斜率与剩余耗时。
pub struct Ect {
    /// 回归斜率，字节/毫秒。
    pub slope: f64,
    /// 预计剩余下载毫秒数。
    pub ms: f64,
}

/// 按 3s 时间轴拟合 ECT，无帧时返回 None。
fn ect(points: &[(u64, u64)], span_len: u64, remain: u64, now_ms: u64) -> Option<Ect> {
    let last = *points.last()?;
    if last.1 == 0 {
        return None;
    }
    let flat_end = (last.1 < span_len).then_some((now_ms as f64, last.1 as f64));
    let all = std::iter::once((0.0, 0.0))
        .chain(points.iter().map(|&(t, b)| (t as f64, b as f64)))
        .chain(flat_end);
    let (mut n, mut st, mut sb, mut stt, mut stb) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for (t, b) in all {
        n += 1.0;
        st += t;
        sb += b;
        stt += t * t;
        stb += t * b;
    }
    let var_t = stt - st * st / n;
    let cov = stb - st * sb / n;
    if var_t <= 0.0 {
        return None;
    }
    let slope = cov / var_t;
    let rate = slope;
    (rate > 0.0).then(|| Ect {
        slope,
        ms: remain as f64 / rate,
    })
}

/// 按预计耗时升序返回有 ECT 的来源。
pub fn source_order(
    sources: &[Arc<Source>],
    spans: &[Option<Span>],
    remain: u64,
    now_ms: u64,
) -> Vec<(usize, Ect)> {
    let mut items: Vec<(usize, Ect)> = sources
        .iter()
        .enumerate()
        .zip(spans)
        .filter_map(|((i, s), sp)| {
            let sp = (*sp)?;
            let pts = lock(&s.points);
            ect(&pts, sp.end - sp.start, remain, now_ms).map(|e| (i, e))
        })
        .collect();
    items.sort_by(|a, b| a.1.ms.total_cmp(&b.1.ms));
    items
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download/worker.rs"]
mod tests;
