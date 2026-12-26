//! 覆盖表：绝对位置落盘、合并重叠、推缺口；只认已落盘字节，不维护任何在管名单。
use std::fs::{File, OpenOptions};
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Span {
    pub start: u64,
    pub end: u64,
}

pub struct Coverage {
    total: u64,
    covered: Vec<Span>,
    covered_bytes: u64,
    file: Option<File>,
    tmp: PathBuf,
}

impl Coverage {
    pub fn new(tmp: PathBuf) -> Self {
        Self {
            total: 0,
            covered: Vec::new(),
            covered_bytes: 0,
            file: None,
            tmp,
        }
    }

    pub fn open(&mut self, total: u64) -> Result<(), String> {
        std::fs::create_dir_all(self.tmp.parent().unwrap_or(Path::new(".")))
            .map_err(|e| format!("建临时目录失败: {e}"))?;
        let _ = std::fs::remove_file(&self.tmp);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&self.tmp)
            .map_err(|e| format!("建临时文件失败: {e}"))?;
        file.set_len(total)
            .map_err(|e| format!("预分配 {total}B 失败: {e}"))?;
        self.file = Some(file);
        self.total = total;
        self.covered.clear();
        self.covered_bytes = 0;
        Ok(())
    }

    /// 绝对位置写入，返回新盖住的字节数（重叠写不重复计）。
    pub fn write_at(&mut self, pos: u64, data: &[u8]) -> Result<u64, String> {
        let file = self.file.as_ref().ok_or_else(|| "覆盖表未定总长".to_string())?;
        let mut off = pos;
        for chunk in data.chunks(1 << 20) {
            file.seek_write(chunk, off)
                .map_err(|e| format!("写盘失败: {e}"))?;
            off += chunk.len() as u64;
        }
        let newly = insert_covered(&mut self.covered, pos, pos + data.len() as u64);
        self.covered_bytes += newly;
        Ok(newly)
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    pub fn done(&self) -> u64 {
        self.covered_bytes
    }

    pub fn is_complete(&self) -> bool {
        self.total > 0 && self.covered_bytes >= self.total
    }

    /// 从 start 起连续盖到的终点。
    pub fn covered_run_end(&self, pos: u64) -> u64 {
        run_end_of(&self.covered, pos)
    }

    /// start 起连续已落盘字节数，钳在 end 内。
    pub fn have_from(&self, start: u64, end: u64) -> u64 {
        (run_end_of(&self.covered, start).min(end)).saturating_sub(start)
    }

    /// 未落盘区间（升序）。
    pub fn gaps(&self) -> Vec<Span> {
        if self.total == 0 {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut expect = 0u64;
        for c in &self.covered {
            if c.start > expect {
                out.push(Span {
                    start: expect,
                    end: c.start,
                });
            }
            if c.end > expect {
                expect = c.end;
            }
        }
        if expect < self.total {
            out.push(Span {
                start: expect,
                end: self.total,
            });
        }
        out
    }

    /// 刷盘并发布到目标路径（同名自动加 (n) 后缀）。
    pub fn finish(&mut self, dest_dir: &Path, name: &str) -> Result<String, String> {
        let file = self.file.take().ok_or_else(|| "临时文件未建".to_string())?;
        file.sync_all().map_err(|e| format!("刷盘失败: {e}"))?;
        drop(file);
        std::fs::create_dir_all(dest_dir).map_err(|e| format!("创建保存目录失败: {e}"))?;
        let first = dest_dir.join(name);
        let dest = if !first.exists() {
            first
        } else {
            let stem = Path::new(name)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(name);
            let ext = Path::new(name)
                .extension()
                .and_then(|s| s.to_str())
                .unwrap_or("");
            let mut found = None;
            for n in 1..=999 {
                let cand = dest_dir.join(if ext.is_empty() {
                    format!("{stem} ({n})")
                } else {
                    format!("{stem} ({n}).{ext}")
                });
                if !cand.exists() {
                    found = Some(cand);
                    break;
                }
            }
            found.ok_or_else(|| "同名文件过多(999 个)".to_string())?
        };
        std::fs::rename(&self.tmp, &dest)
            .or_else(|_| std::fs::copy(&self.tmp, &dest).map(|_| {
                let _ = std::fs::remove_file(&self.tmp);
            }))
            .map_err(|e| format!("发布文件失败: {e}"))?;
        Ok(dest.to_string_lossy().to_string())
    }
}

impl Drop for Coverage {
    fn drop(&mut self) {
        self.file.take();
        let _ = std::fs::remove_file(&self.tmp);
    }
}

fn run_end_of(covered: &[Span], pos: u64) -> u64 {
    let i = covered.partition_point(|s| s.start <= pos);
    if i > 0 && covered[i - 1].end > pos {
        return covered[i - 1].end;
    }
    pos
}

fn insert_covered(covered: &mut Vec<Span>, mut lo: u64, mut hi: u64) -> u64 {
    let mut old = 0u64;
    let i = covered.partition_point(|s| s.start <= lo);
    if i > 0 && covered[i - 1].end >= lo {
        let j = i - 1;
        old += covered[j].end - covered[j].start;
        lo = covered[j].start;
        if covered[j].end > hi {
            hi = covered[j].end;
        }
        covered.remove(j);
    }
    // 从第一个起点不小于 lo 的旧段开始合并：所有被新区间压到的旧段都要扣掉并删除。
    let k = covered.partition_point(|s| s.start < lo);
    while k < covered.len() && covered[k].start <= hi {
        old += covered[k].end - covered[k].start;
        if covered[k].end > hi {
            hi = covered[k].end;
        }
        covered.remove(k);
    }
    covered.insert(covered.partition_point(|s| s.start < lo), Span { start: lo, end: hi });
    hi - lo - old
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_gaps() {
        let mut v = Vec::new();
        assert_eq!(insert_covered(&mut v, 10, 20), 10);
        assert_eq!(insert_covered(&mut v, 15, 30), 10);
        assert_eq!(insert_covered(&mut v, 0, 5), 5);
        assert_eq!(v, vec![Span { start: 0, end: 5 }, Span { start: 10, end: 30 }]);
    }

    #[test]
    fn insert_overlapping_dedupes() {
        // 新写入起点在旧段之前、右边压到旧段：重叠部分不重复计
        let mut v = Vec::new();
        assert_eq!(insert_covered(&mut v, 1000, 2000), 1000);
        assert_eq!(insert_covered(&mut v, 3000, 4600), 1600);
        assert_eq!(insert_covered(&mut v, 2000, 3548), 1000);
        assert_eq!(insert_covered(&mut v, 3548, 5000), 400);
        assert_eq!(v, vec![Span { start: 1000, end: 5000 }]);
        // 新写入整段包住一段旧区间
        let mut v = Vec::new();
        assert_eq!(insert_covered(&mut v, 20, 30), 10);
        assert_eq!(insert_covered(&mut v, 5, 35), 20);
        assert_eq!(v, vec![Span { start: 5, end: 35 }]);
    }
}
