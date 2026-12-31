use super::*;

#[test]
fn render_index_marks_light_theme_before_paint() {
    let dark = render_index(false);
    assert!(dark.contains("<html lang=\"zh\">"), "暗色不加标记");
    assert!(!dark.contains("data-theme"));
    let light = render_index(true);
    assert!(light.contains("<html lang=\"zh\" data-theme=\"light\">"), "亮色在根元素上标记");
    assert_eq!(light.matches("data-theme").count(), 1, "只标一次");
}

#[test]
fn local_host_and_origin_gate() {
    let is_local_host = |h: &str| {
        matches!(crate::server::host_only(&h.to_lowercase()), "127.0.0.1" | "localhost")
    };
    assert!(is_local_host("127.0.0.1:7811"));
    assert!(is_local_host("LOCALHOST:7811"));
    assert!(!is_local_host("evil.com"));
    assert!(!is_local_host("127.0.0.2:7811"));
    let port = base::webui_port();
    assert!(local_origin(&format!("http://127.0.0.1:{port}")));
    assert!(local_origin(&format!("http://localhost:{port}/")));
    assert!(!local_origin(&format!("http://127.0.0.1:{port}@evil.com")));
    assert!(!local_origin("http://evil.com"));
    assert!(!local_origin(""));
}

#[test]
fn local_origin_accepts_bare_host_on_port_80() {
    assert!(local_origin_for("http://127.0.0.1", 80));
    assert!(local_origin_for("http://localhost", 80));
    assert!(local_origin_for("http://127.0.0.1:80", 80), "带显式 :80 也兼容");
    assert!(local_origin_for("http://127.0.0.1/page", 80));
    assert!(!local_origin_for("http://127.0.0.1", 7811), "非默认端口仍须带端口");
    assert!(!local_origin_for("http://evil.com", 80));
}

#[test]
fn hide_window_decision_only_for_browser_success_once() {
    let ok = serde_json::json!({"handoff": true, "finished": true, "stage": "完成"});
    assert!(should_hide_window(&ok, false, true), "浏览器转交成功完成且开关开应触发");
    assert!(!should_hide_window(&ok, false, false), "开关关不触发");
    assert!(!should_hide_window(&ok, true, true), "同一任务重复完成帧不重复触发");
    let manual = serde_json::json!({"handoff": false, "finished": true, "stage": "完成"});
    assert!(!should_hide_window(&manual, false, true), "网页手输不走收窗");
    let running = serde_json::json!({"handoff": true, "finished": false, "stage": "下载中"});
    assert!(!should_hide_window(&running, false, true), "未完成不触发");
    let failed = serde_json::json!({"handoff": true, "finished": true, "stage": "失败", "error": "x"});
    assert!(!should_hide_window(&failed, false, true), "失败不触发");
    let cancelled = serde_json::json!({"handoff": true, "finished": true, "stage": "已取消"});
    assert!(!should_hide_window(&cancelled, false, true), "取消不触发");
}

#[test]
fn same_site_write_rules() {
    let mut h = HeaderMap::new();
    assert!(
        !same_site_write(&h),
        "无 Origin/Referer 且没带 X-GitPort-Request：不再默认放行"
    );
    h.insert("x-gitport-request", HeaderValue::from_static("1"));
    assert!(same_site_write(&h), "带意图头的本机脚本应放行");
    h.remove("x-gitport-request");
    let base = format!("http://127.0.0.1:{}", base::webui_port());
    h.insert("origin", HeaderValue::from_str(&base).unwrap());
    assert!(same_site_write(&h));
    h.insert("origin", HeaderValue::from_static("http://evil.com"));
    assert!(!same_site_write(&h));
    h.remove("origin");
    h.insert(
        "referer",
        HeaderValue::from_str(&format!("{base}/x")).unwrap(),
    );
    assert!(same_site_write(&h));
    h.insert("referer", HeaderValue::from_static("http://evil.com/x"));
    assert!(!same_site_write(&h));
}
