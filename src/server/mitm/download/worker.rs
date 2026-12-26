//! 来源机器人：每镜像一个。拨一条常驻 h2、拨好立刻探路（只取文件大小与首个数据帧）、
//! 按起跑 3s 的时间轴算 ECT。TLS 握手复用 robot::hands，h2 窗口与主程序生产连接池同一套配置。
use super::channel::{
    StreamCtrl, content_range, disposition, disposition_name, header_str, open_range,
};
use super::coverage::Span;
use bytes::Bytes;
use crate::server::upstream::parse_content_range;
use crate::util::LogFn;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

const PROBE_LEN: u64 = 8192;

#[derive(Clone)]
pub struct MirrorConn {
    pub label: String,
    pub send: ::h2::client::SendRequest<bytes::Bytes>,
}

/// 解析 URL 的 host（含端口），用于拨号与 SNI。
pub fn host_of(url: &str) -> Option<String> {
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return None;
    }
    Some(authority.to_string())
}

/// 拨镜像常驻 h2 连接（每来源一条，流在连接上复用）。
pub async fn dial_mirror(label: String, url: String) -> Result<MirrorConn, String> {
    let host = host_of(&url).ok_or_else(|| format!("镜像 URL 无 host: {url}"))?;
    let host_only = host.split(':').next().unwrap_or(&host).to_string();
    let tls = crate::robot::hands::dial_host_h2(&host_only)
        .await
        .map_err(|e| format!("镜像 TLS 握手失败({host_only}): {e}"))?;
    // 与主程序生产连接池同一套窗口配置（robot::h2_handshake）
    let (send, conn) = crate::robot::h2_handshake(tls, &host_only).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(MirrorConn { label, send })
}

pub struct Source {
    pub label: String,
    pub url: String,
    // 来源线程拨好即存入，整轮常驻；没拨上的来源本轮不参与。
    pub conn: std::sync::OnceLock<MirrorConn>,
    // 探路流把手：比选一结束，落选的探路流靠它物理掐掉。
    probe: Mutex<Option<::h2::SendStream<Bytes>>>,
    pub points: Arc<Mutex<Vec<(u64, u64)>>>,
    streams: Arc<Mutex<Vec<Arc<StreamCtrl>>>>,
}

impl Source {
    pub fn new(label: String, url: String) -> Self {
        Self {
            label,
            url,
            conn: std::sync::OnceLock::new(),
            probe: Mutex::new(None),
            points: Arc::new(Mutex::new(Vec::new())),
            streams: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// 常驻连接句柄；只对拨上的来源调用。
    pub fn conn(&self) -> MirrorConn {
        self.conn.get().expect("来源未拨号却要开流").clone()
    }

    /// 物理掐掉本来源的探路流；还没发出或已掐过就是空操作。
    pub fn cut_probe(&self) {
        let send = self.probe.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut s) = send {
            s.send_reset(::h2::Reason::CANCEL);
        }
    }

    pub fn add_stream(&self, ctrl: Arc<StreamCtrl>) {
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(ctrl);
    }

    /// 物理掐掉本来源所有流（keep 那条不动）：立标记 + 对发送端 send_reset；
    /// 交回任务句柄，调用方等它们真正退出后再取缺口快照。
    pub fn kill_streams(&self, keep: Option<&Arc<StreamCtrl>>) -> Vec<tokio::task::JoinHandle<()>> {
        let mut g = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        let mut stopped = Vec::new();
        let mut i = 0;
        while i < g.len() {
            if keep.is_some_and(|k| Arc::ptr_eq(k, &g[i])) {
                i += 1;
            } else {
                let c = g.swap_remove(i);
                c.alive.store(false, Ordering::Relaxed);
                let send = c.send.lock().unwrap_or_else(|e| e.into_inner()).take();
                if let Some(mut s) = send {
                    s.send_reset(::h2::Reason::CANCEL);
                }
                let task = c.task.lock().unwrap_or_else(|e| e.into_inner()).take();
                if let Some(t) = task {
                    stopped.push(t);
                }
            }
        }
        stopped
    }
}

/// 探路上报。第一份合法响应头定分支，所以 200 与 206 的头一到就先报上来。
pub enum ProbeMsg {
    /// 206 的头到了：分支定为分片，这条流接着等首帧
    Head,
    /// 200 的头到了：不支持分片，这条流原样交出，不等数据帧
    Stream {
        idx: usize,
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
    /// 206 的首帧到了
    First {
        idx: usize,
        first: Bytes,
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
}

/// 探路分支的结果。
pub enum Branch {
    /// 200 不支持分片：保留最先给头的来源的流；总长可能没有。
    Stream {
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
    /// 206 支持分片：首帧先到者胜出。
    First {
        first: Bytes,
        total: Option<u64>,
        name: String,
        recv: ::h2::RecvStream,
    },
}

/// 来源线程：拨一条常驻 h2 → 立刻发探路流。合法的响应头一到就上报：200（不支持分片）把流原样交出，
/// 206 等首帧到了再交出。只认两种合法的头：200 且不是网页/JSON；206 且起点为 0。
/// 比选结束后（结果通道已关）落选的探路静默收场；比选中的失败才留日志。拨号失败无论早晚都留日志。
pub async fn probe_task(idx: usize, s: Arc<Source>, tx: mpsc::Sender<ProbeMsg>, log: LogFn) {
    let conn = match dial_mirror(s.label.clone(), s.url.clone()).await {
        Ok(c) => {
            (log)(&format!("[建连] {} ✅h2", s.label));
            c
        }
        Err(e) => return (log)(&format!("[建连] ❌ {e}")),
    };
    let _ = s.conn.set(conn.clone());
    // 拨号期间比选可能已结束：不再发探路请求，连接留着备换源用
    if tx.is_closed() {
        return;
    }
    let opened =
        open_range(&conn, &s.url, 0, PROBE_LEN - 1, Duration::from_secs(30), Some(&s.probe)).await;
    let (parts, mut recv) = match opened {
        Ok(r) => r,
        Err(e) => {
            if !tx.is_closed() {
                (log)(&format!("[探路] {} ❌ {e}", s.label));
            }
            return;
        }
    };
    // 请求发出后比选才结束：主流程扫探路流时这条的把手可能还没存进去，自己掐掉
    if tx.is_closed() {
        s.cut_probe();
        return;
    }
    let status = parts.status.as_u16();
    // 只认两种合法的头：200 且不是网页/JSON（镜像爱拿错误页冒充小文件）；206 且起点为 0
    let ct = header_str(&parts, &http::header::CONTENT_TYPE).to_ascii_lowercase();
    let bad = if status != 200 && status != 206 {
        format!("status={status} 不是 200/206")
    } else if ct.contains("text/html") || ct.contains("json") {
        format!("status={status} 回的是网页/JSON({ct}), 不是文件")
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
        if !tx.is_closed() {
            (log)(&format!("[探路] {} ❌ {bad}", s.label));
        }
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
        // 不支持分片：流原样交出，不等数据帧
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
            if !tx.is_closed() {
                (log)(&format!("[探路] {} ❌ status={status} 读首帧: {e}", s.label));
            }
            return;
        }
        Ok(None) => {
            if !tx.is_closed() {
                (log)(&format!(
                    "[探路] {} ❌ status={status} 没有数据帧流就结束了",
                    s.label
                ));
            }
            return;
        }
        Err(_) => {
            if !tx.is_closed() {
                (log)(&format!(
                    "[探路] {} ❌ status={status} 等首帧 12s 超时",
                    s.label
                ));
            }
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

/// 一条时间轴的 ECT 读数：回归斜率、拟合度、下完剩余字节的预计耗时。
pub struct Ect {
    /// 回归斜率，字节/毫秒
    pub slope: f64,
    /// 拟合度 R²，0 到 1
    pub fit: f64,
    /// 斜率 × 拟合度 折成下完剩余字节的毫秒数
    pub ms: f64,
}

/// 纯 3s 窗口的 ECT：原点 (0,0)、记录的每一帧、未下完的流在 now 处补的平点，一起做最小二乘拟合。
/// 斜率 × 拟合度 = 有效速度，折成下完 remain 字节还要多久。补平点是因为等下一帧是真实发生的；
/// 下完的流不补，时间轴停在下完那一刻。一帧都没有 = 没有 ECT，没有兜底值。
fn ect(points: &[(u64, u64)], span_len: u64, remain: u64, now_ms: u64) -> Option<Ect> {
    let last = *points.last()?;
    if last.1 == 0 {
        return None;
    }
    let flat_end = (last.1 < span_len).then_some((now_ms as f64, last.1 as f64));
    let all = std::iter::once((0.0, 0.0))
        .chain(points.iter().map(|&(t, b)| (t as f64, b as f64)))
        .chain(flat_end);
    let (mut n, mut st, mut sb, mut stt, mut sbb, mut stb) = (0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
    for (t, b) in all {
        n += 1.0;
        st += t;
        sb += b;
        stt += t * t;
        sbb += b * b;
        stb += t * b;
    }
    let var_t = stt - st * st / n;
    let var_b = sbb - sb * sb / n;
    let cov = stb - st * sb / n;
    if var_t <= 0.0 || var_b <= 0.0 {
        return None;
    }
    let slope = cov / var_t;
    let fit = cov * cov / (var_t * var_b);
    let rate = slope * fit;
    (rate > 0.0).then(|| Ect {
        slope,
        fit,
        ms: remain as f64 / rate,
    })
}

/// 只给有 ECT 的来源排：预计耗时从小到大；没有起跑时间轴或一帧都没到的不进名单。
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
            let pts = s.points.lock().unwrap_or_else(|e| e.into_inner());
            ect(&pts, sp.end - sp.start, remain, now_ms).map(|e| (i, e))
        })
        .collect();
    items.sort_by(|a, b| a.1.ms.total_cmp(&b.1.ms));
    items
}

#[cfg(test)]
mod tests {
    use super::*;

    const BIG: u64 = 9_000_000; // 远大于 3s 内能下完的量：没下完
    const REMAIN: u64 = 3_000_000;
    const NOW: u64 = 3_000;

    fn near(a: f64, b: f64, tol: f64) -> bool {
        (a - b).abs() <= tol
    }

    #[test]
    fn ect_is_regression_slope_times_fit() {
        // A 稳定 300KB/s：每 50ms 一帧 15KB → 斜率即速度，拟合度 1，3MB 要 10s
        let mut a = Vec::new();
        let mut b = 0;
        for k in 1..=60u64 {
            b += 15_000;
            a.push((k * 50, b));
        }
        let e = ect(&a, BIG, REMAIN, NOW).unwrap();
        assert!(near(e.slope, 300.0, 1e-6) && near(e.fit, 1.0, 1e-9) && near(e.ms, 10_000.0, 1e-3));

        // B 慢启动：首字节 1s 才到，之后稳定 250KB/s → 接近之后的速度，不像平均法那样摊进启动（平均法 18s）
        let mut slow_start = Vec::new();
        let mut bytes = 0;
        for k in 1..=60u64 {
            bytes += 8_333;
            slow_start.push((1000 + k * (2000 / 60), bytes));
        }
        let e = ect(&slow_start, BIG, REMAIN, NOW).unwrap();
        assert!(e.ms > 10_000.0 && e.ms < 15_000.0);

        // C 先猛后停：0.2s 冲完 400KB 后再不出帧 → 补的平点把它拉平，拟合度很低，排到最后
        let mut burst = Vec::new();
        let mut bytes = 0;
        for k in 1..=25u64 {
            bytes += 16_000;
            burst.push((k * 8, bytes));
        }
        let stalled = ect(&burst, BIG, REMAIN, NOW).unwrap();
        assert!(stalled.fit < 0.25 && stalled.ms > 100_000.0);
        // 同样的帧如果是下完了（片长正好 400KB）：不补平点，时间轴停在 0.2s，速度 2MB/s
        let done = ect(&burst, 400_000, REMAIN, NOW).unwrap();
        assert!(near(done.fit, 1.0, 1e-9) && near(done.ms, 1_500.0, 1e-3));

        // D 提前下完：500KB 一片 0.4s 下完 → 1.25MB/s，3MB 要 2.4s
        let mut early = Vec::new();
        let mut bytes = 0;
        for k in 1..=25u64 {
            bytes += 20_000;
            early.push((k * 16, bytes));
        }
        let e = ect(&early, 500_000, REMAIN, NOW).unwrap();
        assert!(near(e.ms, 2_400.0, 1e-3));

        // E 3s 里只来一帧：有 ECT 但很差
        let one = ect(&[(600, 16_384)], BIG, REMAIN, NOW).unwrap();
        assert!(one.ms > 1_000_000.0);

        // F 一帧都没有：没有 ECT
        assert!(ect(&[], BIG, REMAIN, NOW).is_none());
        assert!(ect(&[(100, 0)], BIG, REMAIN, NOW).is_none());
    }
}
