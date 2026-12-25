//! 分片落盘：探到总长后，在 exe 同目录的临时文件夹里预分配一个等长的临时文件，每帧数据按它在文件里的绝对位置直接写进去；另记一份覆盖表（哪些字节已落盘）。
//! 不按"片起点"往内存块追加——那样每个字节区间任何时刻都只能有一个主人、切尾必须分毫不差，记账漏一处就是坏数据或缺字节；按绝对位置写是幂等的：同一段下重了、切多了，写进去的还是同样的字节。
//! 完成与否只看覆盖表是否盖满；漏片由主流程的兜底清扫补齐。

use std::collections::BTreeMap;
use std::io;
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

/// 临时文件名（下载器同一时刻只跑一个任务）。
const PART_NAME: &str = "download.part";

struct Store {
    /// 本次任务的临时文件夹：任务开始那一刻定下来，之后不再问全局（全局在测试里会被别的用例改掉）。
    dir: PathBuf,
    /// 预分配到总长的临时文件。
    file: Option<std::fs::File>,
    total: u64,
    /// 已落盘区间表：key=起点，value=终点（左闭右开），互不相接、互不重叠。
    covered: BTreeMap<u64, u64>,
    covered_bytes: u64,
    /// 任务已收尾：此后不许再打开临时文件（迟到的探路通道不能把刚删掉的文件夹又建出来）。
    sealed: bool,
}

static STORE: OnceLock<Mutex<Store>> = OnceLock::new();

fn store() -> &'static Mutex<Store> {
    STORE.get_or_init(|| {
        Mutex::new(Store {
            dir: cache_dir(),
            file: None,
            total: 0,
            covered: BTreeMap::new(),
            covered_bytes: 0,
            sealed: false,
        })
    })
}

/// 临时文件夹：exe 同目录下的 .cache/tmp。下载时现建，任务结束由 run() 整个删掉。
pub fn cache_dir() -> PathBuf {
    crate::settings::exe_dir().join(".cache").join("tmp")
}

/// 本次任务的临时文件夹（任务开始时定下的那个）。
pub(crate) fn tmp_dir() -> PathBuf {
    store().lock().unwrap_or_else(|e| e.into_inner()).dir.clone()
}

/// 临时文件路径（分段下载的预分配文件 / 流式下载的顺序写文件共用这个名字）。
pub(crate) fn part_path() -> PathBuf {
    tmp_dir().join(PART_NAME)
}

/// 新任务开始：临时文件夹用默认位置（exe 同目录 .cache/tmp），清掉上一任务的状态，允许打开临时文件。
pub fn begin() {
    begin_in(cache_dir());
}

/// 新任务开始（指定临时文件夹）。测试用私有目录：进程级的 exe 目录在测试里不归自己管。
pub(crate) fn begin_in(dir: PathBuf) {
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    s.dir = dir;
    s.file = None;
    s.total = 0;
    s.covered.clear();
    s.covered_bytes = 0;
    s.sealed = false;
}

/// 任务结束：关掉文件句柄（Windows 上不关句柄删不掉文件夹）、清空状态，并封存。
pub fn seal() {
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    s.file = None;
    s.total = 0;
    s.covered.clear();
    s.covered_bytes = 0;
    s.sealed = true;
}

/// 探到总长后调用：建临时文件夹 + 预分配等长临时文件。重复调用（同一总长）无事发生。
pub fn open(total: u64) -> Result<(), String> {
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    if s.sealed {
        return Err("任务已结束，不再打开临时文件".to_string());
    }
    if s.file.is_some() {
        return if s.total == total {
            Ok(())
        } else {
            Err(format!(
                "临时文件已按 {}B 打开，不能再按 {total}B 重开",
                s.total
            ))
        };
    }
    let dir = s.dir.clone();
    std::fs::create_dir_all(&dir).map_err(|e| format!("建临时文件夹失败: {e}"))?;
    let file = std::fs::File::create(dir.join(PART_NAME))
        .map_err(|e| format!("建临时文件失败: {e}"))?;
    file.set_len(total)
        .map_err(|e| format!("预分配临时文件失败: {e}"))?;
    s.file = Some(file);
    s.total = total;
    Ok(())
}

/// pos 起连续盖到的终点；pos 本身没盖住就返回 pos。
fn run_end_of(covered: &BTreeMap<u64, u64>, pos: u64) -> u64 {
    match covered.range(..=pos).next_back() {
        Some((_, &e)) if e > pos => e,
        _ => pos,
    }
}

/// 续传点：从 start 往后连续盖到了哪（钳在 end 内），即"这片还该从哪开始下"的偏移。
pub fn have_from(start: u64, end: u64) -> u64 {
    let s = store().lock().unwrap_or_else(|e| e.into_inner());
    run_end_of(&s.covered, start).min(end).saturating_sub(start)
}

/// 从 pos 起连续盖到的终点（切尾定边界用）。
pub fn covered_run_end(pos: u64) -> u64 {
    let s = store().lock().unwrap_or_else(|e| e.into_inner());
    run_end_of(&s.covered, pos)
}

/// 把一帧写进文件的绝对位置，返回新盖住的字节数（重复写的部分不计）。
/// 边界防御：区间溢出（含加法溢出）当场拒绝——错误区间进了覆盖表，"盖满"判定会失真。
pub fn write_at(pos: u64, data: &[u8]) -> Result<u64, io::Error> {
    let end = pos
        .checked_add(data.len() as u64)
        .ok_or_else(|| io::Error::other("写入区间加法溢出"))?;
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    // 总长未定案（0）时任何写入都是状态异常，拒绝；已定案则区间越界拒绝。
    if s.total == 0 {
        return Err(io::Error::other("总长未定案, 拒绝写盘"));
    }
    if pos > s.total || end > s.total {
        return Err(io::Error::other(format!(
            "写入越界: [{pos}, {end}) 超出总长 {}",
            s.total
        )));
    }
    let file = s
        .file
        .as_ref()
        .ok_or_else(|| io::Error::other("临时文件未打开"))?;
    let mut off = 0usize;
    while off < data.len() {
        let n = file.seek_write(&data[off..], pos + off as u64)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "临时文件写盘短写",
            ));
        }
        off += n;
    }
    Ok(insert(&mut s, pos, pos + data.len() as u64))
}

/// 插入一段并吸收左右相接/重叠的段，返回新盖住的字节数。
fn insert(s: &mut Store, mut lo: u64, mut hi: u64) -> u64 {
    let covered = &mut s.covered;
    let mut old = 0u64;
    // 左邻：起点不晚于 lo 的最后一段，相接或重叠才吸收。
    if let Some((&ls, &le)) = covered.range(..=lo).next_back() {
        if le >= lo {
            lo = ls;
            hi = hi.max(le);
            old += le - ls;
            covered.remove(&ls);
        }
    }
    // 右侧：起点落在 (lo, hi] 的段都相接或重叠，逐个吸收；必须从 lo 之后找——左边不相邻的段起点 <= lo，不是右邻，吞了它覆盖计数就错了。
    while let Some((&rs, &re)) = covered.range(lo..=hi).next() {
        hi = hi.max(re);
        old += re - rs;
        covered.remove(&rs);
    }
    covered.insert(lo, hi);
    let newly = hi - lo - old;
    s.covered_bytes += newly;
    newly
}

/// 是否已盖满整个文件。
pub fn is_complete() -> bool {
    let s = store().lock().unwrap_or_else(|e| e.into_inner());
    s.total > 0 && s.covered_bytes >= s.total
}

/// 覆盖表里没盖住的区间（升序）。
pub fn gaps() -> Vec<(u64, u64)> {
    let s = store().lock().unwrap_or_else(|e| e.into_inner());
    let mut out = Vec::new();
    let mut expect = 0u64;
    for (&a, &b) in &s.covered {
        if a > expect {
            out.push((expect, a));
        }
        expect = expect.max(b);
    }
    if expect < s.total {
        out.push((expect, s.total));
    }
    out
}

/// 把下好的临时文件放到目标位置：同卷直接改名（原子）；跨卷先拷到目标目录的临时名再改名——
/// 拷贝中途失败删临时文件，绝不把半个最终文件留在目标位置。
pub fn publish(src: &Path, target: &Path) -> Result<(), String> {
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("建目标目录失败: {e}"))?;
    }
    if std::fs::rename(src, target).is_ok() {
        return Ok(());
    }
    let parent = target.parent().ok_or("目标位置无父目录")?;
    let staged = parent.join(format!(
        "{}.staging",
        target.file_name().and_then(|n| n.to_str()).unwrap_or("download")
    ));
    let _ = std::fs::remove_file(&staged);
    std::fs::copy(src, &staged).map_err(|e| {
        let _ = std::fs::remove_file(&staged);
        format!("跨卷拷贝失败: {e}")
    })?;
    std::fs::rename(&staged, target).map_err(|e| {
        let _ = std::fs::remove_file(&staged);
        format!("跨卷发布改名失败: {e}")
    })?;
    std::fs::remove_file(src).map_err(|e| format!("删临时文件失败: {e}"))?;
    Ok(())
}

/// 收尾：必须已盖满（覆盖表恰为一段 [0,total)——长度对但中间有缺口的坏账在这里拦下）。刷盘、关句柄，再把临时文件放到目标位置。返回总长。
pub fn finish(target: &Path) -> Result<u64, String> {
    let total = {
        let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
        if s.total == 0 || s.covered_bytes < s.total {
            return Err(format!(
                "分片未收齐: {}/{}B",
                s.covered_bytes, s.total
            ));
        }
        let contiguous = s.covered.len() == 1
            && s.covered.first_key_value().is_some_and(|(&lo, &hi)| lo == 0 && hi == s.total);
        if !contiguous {
            return Err(format!(
                "覆盖表形状异常({} 段), 拒绝发布",
                s.covered.len()
            ));
        }
        if let Some(f) = s.file.as_ref() {
            f.sync_all().map_err(|e| format!("刷盘失败: {e}"))?;
        }
        s.file = None;
        s.total
    };
    publish(&part_path(), target)?;
    Ok(total)
}

/// 起点推进校验：start 必须恰等于期望游标（缺口/重叠即 Err）。shard_fetch 拼装用。
pub(crate) fn check_sequential(start: u64, expect: u64) -> Result<(), String> {
    if start != expect {
        return Err(format!(
            "分片不连续: 期望起点 {expect}, 实得 {start} (缺口 {}, 重叠 {})",
            start.saturating_sub(expect),
            expect.saturating_sub(start)
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download_cache.rs"]
mod tests;
