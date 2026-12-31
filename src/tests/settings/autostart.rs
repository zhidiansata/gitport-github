use super::*;

#[test]
fn autostart_cmd_parse() {
    assert_eq!(
        parse_exe_path(r#""C:\x\a.exe" -tray"#),
        Some("C:\\x\\a.exe")
    );
    assert_eq!(
        parse_exe_path(r#""C:\no\such.exe" -tray"#),
        Some("C:\\no\\such.exe")
    );
    assert_eq!(parse_exe_path("C:\\x\\a.exe"), Some("C:\\x\\a.exe"));
    assert_eq!(parse_exe_path(""), None);
    assert_eq!(parse_exe_path("   "), None);
}

