//! 分片落盘纯逻辑单测，不碰真实网络；落盘状态进程级全局，并行互踩故全部串行、各用私有临时目录。

use super::*;

fn lock() -> std::sync::MutexGuard<'static, ()> {
    crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

/// 本次用的私有临时目录（进程级的 exe 目录在测试里会被别的用例改掉/删掉，不能依赖）。
fn private_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "gitport-dlcache-{}-{tag}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    begin_in(dir.clone());
    dir
}

#[test]
fn write_at_tracks_coverage_and_skips_duplicates() {
    let _g = lock();
    let dir = private_dir("cov");
    open(10).expect("开临时文件");
    assert_eq!(have_from(0, 10), 0, "还没写：从头下");
    assert_eq!(write_at(0, b"abc").unwrap(), 3);
    // 和 [0,3) 不相邻的一段：各算各的，不许把左边不相邻的段当成右邻吞掉。
    assert_eq!(write_at(5, b"XYZ").unwrap(), 3);
    assert_eq!(have_from(0, 10), 3, "从 0 连续盖到 3");
    assert_eq!(have_from(3, 10), 0, "3 没盖住：续传点不动");
    assert_eq!(have_from(5, 10), 3, "从 5 连续盖到 8");
    assert_eq!(covered_run_end(5), 8, "切尾定边界看连续盖到哪");
    assert_eq!(covered_run_end(4), 4, "没盖住的起点原样返回");
    assert_eq!(gaps(), vec![(3, 5), (8, 10)]);
    assert!(!is_complete());
    // 补上中间缺口：和左右两段合成 [0, 8)，重复写的字节不计入进度。
    assert_eq!(write_at(2, b"cde").unwrap(), 2, "只有 c 是新盖住的");
    assert_eq!(gaps(), vec![(8, 10)]);
    assert_eq!(write_at(8, b"ij").unwrap(), 2);
    assert!(is_complete(), "盖满即完成");
    assert!(gaps().is_empty());
    seal();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn finish_requires_full_coverage_then_publishes() {
    let _g = lock();
    let dir = private_dir("fin");
    open(6).expect("开临时文件");
    write_at(0, b"AAAA").unwrap();
    let target = dir.join("merged.bin");
    assert!(finish(&target).is_err(), "没盖满不许收尾");
    write_at(4, b"BB").unwrap();
    assert_eq!(finish(&target).expect("收尾"), 6);
    assert_eq!(std::fs::read(&target).unwrap(), b"AAAABB");
    assert!(!part_path().exists(), "临时文件已放到目标位置");
    seal();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn sealed_store_refuses_to_reopen() {
    let _g = lock();
    let dir = private_dir("seal");
    open(4).expect("开临时文件");
    seal();
    assert!(open(4).is_err(), "任务结束后迟到的通道不许再建临时文件");
    assert!(write_at(0, b"a").is_err(), "句柄已关，写盘必须报错而不是悄悄丢");
    begin_in(dir.clone());
    assert!(open(4).is_ok(), "新任务开始后重新允许");
    seal();
    let _ = std::fs::remove_dir_all(dir);
}
