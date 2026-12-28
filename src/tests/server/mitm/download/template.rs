//! 镜像模板填充测试。

use super::{fill_template, UNRESERVED_SET};
use percent_encoding::utf8_percent_encode;

const ORIG: &str = "https://github.com/owner/repo/releases/download/v1/f.zip";

#[test]
fn url_noscheme_drops_scheme_but_keeps_full_path() {
    assert_eq!(
        fill_template("{mirror}/{url_noscheme}".to_string(), "https://gh.meali.top", ORIG),
        "https://gh.meali.top/github.com/owner/repo/releases/download/v1/f.zip"
    );
}

#[test]
fn legacy_templates_unchanged() {
    assert_eq!(
        fill_template("{mirror}/{url}".to_string(), "https://gh-proxy.org", ORIG),
        format!("https://gh-proxy.org/{ORIG}")
    );
    assert_eq!(
        fill_template("{mirror}/{url_enc}".to_string(), "https://m", ORIG),
        format!("https://m/{}", utf8_percent_encode(ORIG, UNRESERVED_SET))
    );
}

#[test]
fn empty_template_is_left_as_is() {
    assert_eq!(fill_template(String::new(), "https://m", ORIG), "");
}