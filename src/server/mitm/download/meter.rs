//! 通道测速时间轴：每条通道（一次连接跑数据）一条轴，帧到达即记 (时刻, 字节数)。
//! 片结束封板转只读；只在本地使用，全局自增号只供日志区分。
//! 来源速度不走这里：按来源汇总最近到货字节现算（见 worker 的 RobotState::live_speed），
//! 免得一换片时间轴就断档。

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
