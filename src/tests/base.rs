use super::*;
use std::path::PathBuf;

/// 测试临时目录：进程号+原子序号防撞，tag 区分用途；先清残留再建。
pub(crate) fn test_tmpdir(tag: &str) -> PathBuf {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("gitport_test_{}_{tag}_{n}", std::process::id()));
    // 清理旧目录防残留干扰。
    let _ = std::fs::remove_dir_all(&d);
    if let Err(e) = std::fs::create_dir_all(&d) {
        panic!("测试临时目录创建失败 {d:?}: {e}");
    }
    d
}

fn no_tmp_left(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".tmp"))
        .collect()
}

/// 成功写盘后无 tmp 残留。
#[test]
fn atomic_write_success_leaves_no_tmp() {
    let dir = std::env::temp_dir().join("gitport_fsx_ok");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let target = dir.join("settings.json");
    write_atomic(&target, b"hello").unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"hello");
    assert!(
        no_tmp_left(&dir).is_empty(),
        "成功写盘不许留 tmp: {:?}",
        no_tmp_left(&dir)
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// rename 失败时守卫清理 tmp。
#[test]
fn failed_rename_cleans_tmp() {
    let dir = std::env::temp_dir().join("gitport_fsx_fail");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let target_is_dir = dir.join("target");
    std::fs::create_dir(&target_is_dir).unwrap();
    let r = write_atomic(&target_is_dir, b"data");
    assert!(r.is_err(), "rename 到目录路径必须失败");
    assert!(
        no_tmp_left(&dir).is_empty(),
        "失败路径不许留 tmp: {:?}",
        no_tmp_left(&dir)
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
