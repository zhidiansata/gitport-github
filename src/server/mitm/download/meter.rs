//! 通道测速时间轴：每条通道（一次连接跑数据）一条轴，帧到达即记 (时刻, 字节数)。
//! 片结束封板转只读；只在本地使用，全局自增号只供日志区分。

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) struct Meter {
    /// 全局测速轴号。
    pub(crate) id: u64,
    /// 开表时刻（连接开始跑数据）。
    t0: Instant,
    samples: Mutex<Vec<(Instant, u64)>>,
    done: AtomicBool,
}

impl Meter {
    /// 帧到达：记 (到达时刻, 数据包大小)。仅本通道帧循环调用（单写者）；封板后忽略。
    pub(crate) fn record(&self, n: u64) {
        if self.done.load(Ordering::Relaxed) {
            return;
        }
        self.samples
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((Instant::now(), n));
    }

    /// 封板：片完成，轴转只读。
    pub(crate) fn seal(&self) {
        self.done.store(true, Ordering::Relaxed);
    }

    /// 是否已有采样（首帧已到 = 过爬坡期，读预算切自适应档）。
    pub(crate) fn has_samples(&self) -> bool {
        !self.samples.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    /// 首帧延迟 ms（首采样时刻 − 开表时刻）；无采样 = None。
    pub(crate) fn first_frame_ms(&self) -> Option<u64> {
        let s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        s.first().map(|(t, _)| (*t - self.t0).as_millis() as u64)
    }

    /// 速率 (B/ms)：总字节 ÷ 时间跨度（首帧到末帧的墙上时间）。
    /// 不用逐帧间隔——取帧间隔不是传输耗时，微秒级的连续取帧会把速率撬到天文数字。
    /// 总跨度把等待、停顿、流控都算进去，得到的是链路吞吐。跨度 0 或样本 <2 记 0。
    pub(crate) fn robust_rate(&self) -> (f64, f64) {
        let s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        if s.len() < 2 {
            return (0.0, 0.0);
        }
        let total: u64 = s.iter().map(|(_, n)| n).sum();
        let ms = (s[s.len() - 1].0 - s[0].0).as_secs_f64() * 1000.0;
        (if ms > 0.0 { total as f64 / ms } else { 0.0 }, 0.0)
    }
}

/// 开一条新的测速轴，拿全局轴号。
pub(crate) fn open() -> Arc<Meter> {
    Arc::new(Meter {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        t0: Instant::now(),
        samples: Mutex::new(Vec::new()),
        done: AtomicBool::new(false),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn rate_is_total_bytes_over_span_not_per_frame_gap() {
        let base = Instant::now();
        let at = |ms_ago: u64| base - Duration::from_millis(ms_ago);
        // 6 帧共 50400B，首末跨度 531ms → 约 94.9 B/ms。
        // 若用逐帧间隔，at(80)→at(79) 那 1ms 里 50000B 会算出 50000 B/ms 的虚高速率。
        let m = Meter {
            id: 99,
            t0: at(600),
            samples: Mutex::new(vec![
                (at(600), 100),
                (at(590), 100),
                (at(90), 100),   // 500ms 停顿
                (at(80), 100),
                (at(79), 50000), // 连续取帧里的大包
                (at(69), 100),
            ]),
            done: AtomicBool::new(false),
        };
        let (rate, _) = m.robust_rate();
        let total = 100u64 + 100 + 100 + 100 + 50000 + 100; // 50400
        let expect = total as f64 / 531.0;
        assert!(
            (rate - expect).abs() < 1.0,
            "速率应为 总字节÷跨度 = {expect:.2} B/ms, 得 {rate:.2}"
        );
        assert!(rate < 1000.0, "不得被 1ms 内的大包撬到虚高: {rate}");
    }

    #[test]
    fn rate_is_zero_when_span_collapses() {
        let base = Instant::now();
        let m = Meter {
            id: 98,
            t0: base,
            samples: Mutex::new(vec![(base, 100), (base, 100)]), // 同一时刻两帧，跨度 0
            done: AtomicBool::new(false),
        };
        assert_eq!(m.robust_rate().0, 0.0, "跨度 0 记 0");
    }

}
