//! 按 settings.json 中的模板展开镜像 URL。

use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

pub(crate) const UNRESERVED_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// 替换模板占位符生成镜像 URL。
pub(crate) fn fill_template(tpl: String, mirror: &str, orig_url: &str) -> String {
    let after_scheme = orig_url
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(orig_url);
    let (_, path) = after_scheme.split_once('/').unwrap_or((after_scheme, ""));
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let owner = segs.first().copied().unwrap_or("");
    let repo = segs.get(1).copied().unwrap_or("");
    let reference = segs.get(2).copied().unwrap_or("");
    let path_rest = if segs.len() > 3 {
        segs[3..].join("/")
    } else {
        String::new()
    };
    // {url_noscheme} 去掉 scheme，兼容只认裸路径的镜像。
    let url_noscheme = after_scheme;
    let mut out = tpl
        .replace("{mirror}", mirror)
        .replace("{url}", orig_url)
        .replace("{url_noscheme}", url_noscheme)
        .replace("{owner}", owner)
        .replace("{repo}", repo)
        .replace("{ref}", reference)
        .replace("{path}", &path_rest);
    if out.contains("{url_enc}") {
        out = out.replace(
            "{url_enc}",
            &utf8_percent_encode(orig_url, UNRESERVED_SET).to_string(),
        );
    }
    out
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download/template.rs"]
mod tests;