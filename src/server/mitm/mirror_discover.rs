//! 镜像用法探测：webui 添加镜像时试探已知用法模板，首个命中存档；不碰下载门/通道架。

use crate::server::upstream::{self, BROWSER_UA as MIRROR_UA};
use crate::util::LogFn;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

const UNRESERVED_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// 填模板：原链接拆段逐占位符替换（含 {url_enc}）；下载器共用这份实现，避免两处漂移。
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
    // {url_noscheme}：去掉 scheme 的裸路径（gh.meali.top 这类只认 mirror/github.com/...，带 https:// 会被 307 到编码路径、Range 被 CF 缓存吞掉）。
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

/// 用法试探：样本套已知用法并发真拉，首个命中模板存档；样本用 README、不带 Range。
pub(crate) async fn discover_template(mirror: &str, log: &LogFn) -> Result<String, String> {
    const SAMPLE: &str =
        "https://raw.githubusercontent.com/zhidian-cmd/gitport-github/main/README.md";
    const USAGE_TEMPLATES: &[&str] = &[
        "{mirror}/{url}",
        "{mirror}/{url_noscheme}",
        "{mirror}/{url_enc}",
        "{mirror}/?url={url}",
        "{mirror}/?url={url_enc}",
        "{mirror}/gh/{owner}/{repo}@{ref}/{path}",
    ];
    (log)(&format!(
        "[镜像] {mirror} 用法试探开始({} 种已知用法, 并发)",
        USAGE_TEMPLATES.len()
    ));
    let probes = USAGE_TEMPLATES.iter().map(|tpl| async move {
        let url = fill_template((*tpl).to_string(), mirror, SAMPLE);
        let req = match hyper::Request::builder()
            .method(http::Method::GET)
            .uri(&url)
            .header(http::header::USER_AGENT, MIRROR_UA)
            .body(upstream::empty_body())
        {
            Ok(r) => r,
            Err(e) => return (*tpl, format!("请求构造失败: {e}")),
        };
        // 超时覆盖拨号、响应头、正文读取整段；正文用同一份 identity 内容判定是否真拿到测试文件。
        let probe = async {
            let host = req.uri().host().unwrap_or_default().to_lowercase();
            let tls = crate::robot::hands::dial_host(&host, b"http/1.1")
                .await
                .map_err(|e| format!("镜像拨号失败: {e}"))?;
            let resp = upstream::h1_send(tokio_util::either::Either::Right(tls), req)
                .await
                .map_err(|e| format!("拉取失败: {e}"))?;
            let status = resp.status();
            let ct = resp
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_ascii_lowercase();
            if !matches!(status, http::StatusCode::OK | http::StatusCode::PARTIAL_CONTENT) {
                return Err(format!("状态 {status}"));
            }
            if ct.contains("text/html") {
                return Err("响应是 HTML(挑战/错误页)".to_string());
            }
            if ct.contains("json") {
                return Err(format!("响应是 JSON(错误页/接口返回): {ct}"));
            }
            let mut body = resp.into_body();
            let mut n = 0usize;
            loop {
                match http_body_util::BodyExt::frame(&mut body).await {
                    Some(Ok(f)) => {
                        n += f.data_ref().map(|d| d.len()).unwrap_or(0);
                    }
                    Some(Err(e)) => return Err(format!("体流错误: {e}")),
                    None => break,
                }
                if n >= 16 {
                    break;
                }
            }
            if n < 16 {
                return Err(format!("数据只收到 {n}B"));
            }
            Ok(())
        };
        match tokio::time::timeout(std::time::Duration::from_secs(8), probe).await {
            Err(_) => (*tpl, "响应预算超时".to_string()),
            Ok(Ok(())) => (*tpl, String::new()),
            Ok(Err(e)) => (*tpl, e),
        }
    });
    let results = futures_util::future::join_all(probes).await;
    for (tpl, verdict) in &results {
        if verdict.is_empty() {
            (log)(&format!("[镜像] {mirror} 用法试探命中: {tpl}"));
            return Ok((*tpl).to_string());
        }
        (log)(&format!("[镜像] {mirror} 模式 {tpl} 不符: {verdict}"));
    }
    Err("试遍已知用法都不匹配".to_string())
}

#[cfg(test)]
#[path = "../../tests/server/mitm/mirror_discover.rs"]
mod tests;
