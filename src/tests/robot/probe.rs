use super::*;
use std::sync::Arc;

// 空路由表立即返回并复位防重入标志。
#[tokio::test]
async fn probe_resets_running_flag_when_table_empty() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::resolver::install(vec![], Vec::new());
    assert!(crate::resolver::probe_targets().is_empty(), "空表时无测速目标");
    let log: LogFn = Arc::new(|_| {});
    let report = probe_serial_domains(&log).await;
    assert!(report.contains("路由表未装载"), "{report}");
    assert!(
        !PROBE_RUNNING.load(std::sync::atomic::Ordering::SeqCst),
        "提前返回也必须复位防重入标志"
    );
    crate::resolver::install(vec![], Vec::new()); // 清场
}

// 测速收尾：延迟写回 routes.json，独立游标文件清空。
#[test]
fn save_results_persists_latency_and_clears_cursor_file() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_probe_save_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("routes.json"),
        r#"{
  "ips": [{"ip": "127.0.0.1", "hosts": ["github.com"]}],
  "routes": {"content": []}
}"#,
    )
    .unwrap();
    crate::resolver::load(&dir, None).unwrap();
    crate::robot::cursor::init(&dir).unwrap();
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    crate::robot::cursor_note(&route, "127.0.0.1");
    assert_eq!(crate::robot::cursor_of("github.com").as_deref(), Some("127.0.0.1"));

    crate::resolver::set_latency("127.0.0.1", 77);
    save_results();
    crate::runtime::flush();

    assert_eq!(
        crate::robot::cursor_of("github.com"),
        None,
        "测速收尾必须清掉内存游标"
    );
    let saved_cursors = std::fs::read_to_string(dir.join(".cache").join("cursors.json")).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved_cursors).unwrap();
    assert_eq!(val, serde_json::json!({}), "测速收尾游标落盘为空");
    assert!(
        !dir.join(".cache").join("encoding.json").exists(),
        "清游标不得创建压缩文件"
    );
    let saved: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("routes.json")).unwrap()).unwrap();
    let hit = saved["ips"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["ip"] == "127.0.0.1")
        .expect("IP 仍在表内");
    assert_eq!(hit["latency"], 77, "实测延迟应随测速写回 routes.json");
    let _ = std::fs::remove_dir_all(&dir);
}

// 失败只返回不通结果，清零旧延迟，保存时不写 latency 键。
#[tokio::test]
async fn probe_failure_clears_latency_and_omits_saved_key() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_probe_fail_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("routes.json"),
        r#"{
  "ips": [{"ip": "127.0.0.1", "hosts": ["github.com"], "latency": 77}],
  "routes": {"content": []}
}"#,
    )
    .unwrap();
    crate::resolver::load(&dir, None).unwrap();
    crate::runtime::init(&dir).unwrap();
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let p = l.local_addr().unwrap().port();
        drop(l);
        p
    };
    crate::robot::hands::set_dial_port(port);
    let targets = crate::resolver::probe_targets();
    assert_eq!(targets, vec!["127.0.0.1"]);
    let log: LogFn = Arc::new(|_| {});
    let results = probe_serial_ips(&targets, &log).await;
    assert_eq!(
        results,
        vec![ProbeResult {
            ip: "127.0.0.1".to_string(),
            latency_ms: None,
        }]
    );
    let batch: Vec<(String, Option<u64>)> = results
        .iter()
        .map(|r| (r.ip.clone(), r.latency_ms))
        .collect();
    crate::resolver::apply_probe_results(&batch);
    save_results();
    let saved: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("routes.json")).unwrap()).unwrap();
    let hit = saved["ips"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["ip"] == "127.0.0.1")
        .unwrap();
    assert!(hit.get("latency").is_none(), "失败后不写 latency 键: {hit}");
    crate::robot::hands::set_dial_port(0);
    let _ = std::fs::remove_dir_all(&dir);
}

// 测速权获取、释放与守卫复位。
#[test]
fn probe_begin_guard_roundtrip() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    assert!(probe_begin(), "首次应获得执行权");
    assert!(!probe_begin(), "进行中再取应失败（防重入）");
    drop(crate::robot::probe::ProbeGuard);
    assert!(probe_begin(), "释放后应可再次获得");
    drop(crate::robot::probe::ProbeGuard);
}
