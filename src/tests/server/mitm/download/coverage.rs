//! 覆盖表钉子：区间合并、空隙计算与随机位图对拍。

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

/// 定向边界：首尾相接、完全重复、逆序、整段包含旧段。
#[test]
fn insert_edge_shapes() {
    // 首尾相接：合并成一段，不产生空隙。
    let mut v = Vec::new();
    assert_eq!(insert_covered(&mut v, 0, 10), 10);
    assert_eq!(insert_covered(&mut v, 10, 20), 10);
    assert_eq!(v, vec![Span { start: 0, end: 20 }]);
    // 完全重复：零新增。
    assert_eq!(insert_covered(&mut v, 0, 20), 0);
    // 逆序写入：仍合并、计数正确。
    let mut v = Vec::new();
    assert_eq!(insert_covered(&mut v, 40, 50), 10);
    assert_eq!(insert_covered(&mut v, 30, 40), 10);
    assert_eq!(insert_covered(&mut v, 20, 30), 10);
    assert_eq!(v, vec![Span { start: 20, end: 50 }]);
    // 整段包含旧段：旧段不重复计。
    let mut v = Vec::new();
    assert_eq!(insert_covered(&mut v, 10, 20), 10);
    assert_eq!(insert_covered(&mut v, 0, 30), 20);
    assert_eq!(v, vec![Span { start: 0, end: 30 }]);
}

/// 随机对拍：insert_covered 的结果必须与朴素位图一致（段列表、新增计数、gaps 三方对照）。
#[test]
fn insert_matches_bitmap_randomly() {
    // xorshift64 伪随机，零依赖。
    let mut seed: u64 = 0x9E3779B97F4A7C15;
    let mut rng = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    const TOTAL: u64 = 500;
    let mut covered: Vec<Span> = Vec::new();
    let mut bitmap = vec![false; TOTAL as usize];
    for _ in 0..2000 {
        let lo = (rng() % (TOTAL + 2)) as u64; // 允许越界一步，钉住不炸
        let len = (rng() % 60) as u64;
        let hi = lo.saturating_add(len).min(TOTAL).max(lo);
        if hi <= lo {
            continue; // 生产路径从不空写，契约外输入不进对拍
        }
        let before: u64 = bitmap.iter().filter(|&&b| b).count() as u64;
        let newly = insert_covered(&mut covered, lo, hi);
        for b in bitmap.iter_mut().take(hi as usize).skip(lo.min(hi) as usize) {
            *b = true;
        }
        let after: u64 = bitmap.iter().filter(|&&b| b).count() as u64;
        assert_eq!(newly, after - before, "新增计数不符: 写 [{lo},{hi})");

        // covered 段列表必须与位图推出的区间完全一致。
        let mut expect: Vec<Span> = Vec::new();
        let mut i = 0usize;
        while i < bitmap.len() {
            if bitmap[i] {
                let s = i;
                while i < bitmap.len() && bitmap[i] {
                    i += 1;
                }
                expect.push(Span { start: s as u64, end: i as u64 });
            } else {
                i += 1;
            }
        }
        assert_eq!(covered, expect, "段列表与位图不符: 写 [{lo},{hi})");

        // gaps 必须是位图空隙（gaps 按 TOTAL 全域算）。
        let mut gap_expect: Vec<Span> = Vec::new();
        let mut i = 0usize;
        while i < bitmap.len() {
            if !bitmap[i] {
                let s = i;
                while i < bitmap.len() && !bitmap[i] {
                    i += 1;
                }
                gap_expect.push(Span { start: s as u64, end: i as u64 });
            } else {
                i += 1;
            }
        }
        let gaps: Vec<Span> = {
            let mut out = Vec::new();
            let mut expect_pos = 0u64;
            for c in &covered {
                if c.start > expect_pos {
                    out.push(Span { start: expect_pos, end: c.start });
                }
                if c.end > expect_pos {
                    expect_pos = c.end;
                }
            }
            if expect_pos < TOTAL {
                out.push(Span { start: expect_pos, end: TOTAL });
            }
            out
        };
        assert_eq!(gaps, gap_expect, "空隙与位图不符: 写 [{lo},{hi})");
    }
}

fn scratch(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let root = std::env::temp_dir().join(format!("gitport_cov_{}_{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    (root.join("part.tmp"), root.join("out"))
}

/// 覆盖表真实落盘：部分写后 have_from/gaps 正确；写满后 complete、gaps 为空、finish 发布出完整文件且临时文件消失。
#[test]
fn coverage_write_have_gaps_and_finish() {
    let (tmp, out) = scratch("full");
    let mut cov = Coverage::new(tmp.clone());
    assert!(cov.write_at(0, b"x").is_err(), "未 open 不能写");

    cov.open(10).unwrap();
    assert_eq!(cov.total(), 10);
    assert!(!cov.is_complete());
    assert_eq!(cov.gaps(), vec![Span { start: 0, end: 10 }]);

    assert_eq!(cov.write_at(3, b"abcd").unwrap(), 4);
    assert_eq!(cov.write_at(5, b"cdef").unwrap(), 2, "重叠部分不重复计");
    assert_eq!(cov.done(), 6);
    assert_eq!(cov.have_from(0, 10), 0, "0 未覆盖");
    assert_eq!(cov.have_from(3, 10), 6, "从 3 到 9 连续 6B 已覆盖");
    assert_eq!(cov.have_from(7, 9), 2, "连续长度要钳在 end 内");
    assert_eq!(
        cov.gaps(),
        vec![Span { start: 0, end: 3 }, Span { start: 9, end: 10 }]
    );
    assert!(!cov.is_complete());

    assert_eq!(cov.write_at(0, b"0123456789").unwrap(), 4, "整段补齐，仅 0..3 和 9..10 是新增");
    assert_eq!(cov.done(), 10);
    assert!(cov.is_complete());
    assert!(cov.gaps().is_empty());

    let path = cov.finish(&out, "file.bin").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"0123456789");
    assert!(!tmp.exists(), "finish 后临时文件应已移走");
    std::fs::remove_dir_all(out.parent().unwrap()).unwrap();
}

/// 同名发布自动加 (n) 后缀，不覆盖已有文件。
#[test]
fn coverage_finish_avoids_overwriting_existing_names() {
    let (tmp, out) = scratch("collide");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("a.bin"), b"old").unwrap();
    let mut cov = Coverage::new(tmp);
    cov.open(5).unwrap();
    cov.write_at(0, b"hello").unwrap();
    let p1 = cov.finish(&out, "a.bin").unwrap();
    assert_eq!(p1, out.join("a (1).bin").to_string_lossy());
    assert_eq!(std::fs::read(out.join("a.bin")).unwrap(), b"old", "已有文件不得被覆盖");
    assert_eq!(std::fs::read(&p1).unwrap(), b"hello");

    let tmp2 = out.join("part2.tmp");
    let mut cov2 = Coverage::new(tmp2);
    cov2.open(5).unwrap();
    cov2.write_at(0, b"world").unwrap();
    let p2 = cov2.finish(&out, "a.bin").unwrap();
    assert_eq!(p2, out.join("a (2).bin").to_string_lossy());
    assert_eq!(std::fs::read(&p2).unwrap(), b"world");
    std::fs::remove_dir_all(out.parent().unwrap()).unwrap();
}

/// 未 open 就 finish 返回明确错误；Drop 清走临时文件。
#[test]
fn coverage_unopened_and_drop_cleanup() {
    let (tmp, out) = scratch("drop");
    let err = Coverage::new(tmp.clone()).finish(&out, "x").unwrap_err();
    assert!(err.contains("临时文件未建"), "实际: {err}");

    let mut cov = Coverage::new(tmp.clone());
    cov.open(4).unwrap();
    cov.write_at(0, b"abcd").unwrap();
    assert!(tmp.exists());
    drop(cov);
    assert!(!tmp.exists(), "Drop 应删除临时文件");
    std::fs::remove_dir_all(tmp.parent().unwrap()).unwrap();
}
