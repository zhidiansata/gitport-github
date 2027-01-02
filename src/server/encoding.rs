//! 压缩协商：编码枚举、客户端能力判断、实测推断与记账。

use crate::base::LogFn;

/// 域名压缩能力，Any 表示未知且不落盘。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Encoding {
    Br,
    Zstd,
    Gzip,
    Deflate,
    /// 未知：全发常见编码并观察结果。
    Any,
}

impl Encoding {
    /// 枚举对应的配置码；Any 无码。
    pub fn code(self) -> Option<&'static str> {
        match self {
            Encoding::Br => Some("br"),
            Encoding::Zstd => Some("zstd"),
            Encoding::Gzip => Some("gzip"),
            Encoding::Deflate => Some("deflate"),
            Encoding::Any => None,
        }
    }

    /// 配置码精确转枚举，未知返回 Any。
    pub fn from_code(code: &str) -> Encoding {
        match code {
            "br" => Encoding::Br,
            "zstd" => Encoding::Zstd,
            "gzip" => Encoding::Gzip,
            "deflate" => Encoding::Deflate,
            _ => Encoding::Any,
        }
    }

    /// 按标记与客户端能力取交集生成 accept-encoding。
    pub fn accept_value(
        self,
        client_br: bool,
        client_zstd: bool,
        client_gzip: bool,
        client_deflate: bool,
    ) -> Option<String> {
        let caps = [
            (Encoding::Br, client_br),
            (Encoding::Zstd, client_zstd),
            (Encoding::Gzip, client_gzip),
            (Encoding::Deflate, client_deflate),
        ];
        if self == Encoding::Any {
            let got: Vec<&str> = caps
                .iter()
                .filter(|(_, ok)| *ok)
                .filter_map(|(e, _)| e.code())
                .collect();
            return (!got.is_empty()).then(|| got.join(", "));
        }
        caps.iter()
            .find(|(e, ok)| *e == self && *ok)
            .and_then(|(e, _)| e.code())
            .map(str::to_string)
    }
}

/// 判断客户端是否接受指定压缩编码。
pub(crate) fn accepts_token<B>(req: &hyper::Request<B>, token: &str) -> bool {
    req.headers()
        .get("accept-encoding")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',').any(|item| {
                // 按分号切段去首尾空白，首段精确等于 token；首个 q= 为准。
                let mut ps = item.split(';').map(str::trim);
                ps.next().is_some_and(|p| p.eq_ignore_ascii_case(token))
                    && ps.find_map(|p| p.strip_prefix("q=")).map_or(true, |q| {
                        !(q == "0"
                            || q.strip_prefix("0.").is_some_and(|r| r.chars().all(|c| c == '0')))
                    })
            })
        })
}

/// 仅在发过 br 且响应为清单内编码时更新压缩能力，identity 不记结论。
pub(crate) fn infer_encoding(
    sent_accept: Option<&str>,
    got_encoding: Option<&str>,
) -> Option<Encoding> {
    let sent = sent_accept?;
    if !sent
        .split(',')
        .any(|t| t.trim().eq_ignore_ascii_case("br"))
    {
        return None;
    }
    // 无压缩头或 identity 时不更新结论；观察值先转小写。
    let got = got_encoding?.trim().to_ascii_lowercase();
    if got == "identity" || got.is_empty() {
        return None;
    }
    // 响应编码不在发送清单内时不更新结论。
    if !sent
        .split(',')
        .any(|t| t.trim().eq_ignore_ascii_case(&got))
    {
        return None;
    }
    // 配置码精确转枚举，未知忽略。
    match Encoding::from_code(&got) {
        Encoding::Any => None,
        e => Some(e),
    }
}

/// 首次得出压缩结论时写回 .cache/encoding.json。
pub(crate) fn observe(host: &str, sent: Option<&str>, headers: &hyper::HeaderMap, log: &LogFn) {
    let got = headers.get("content-encoding").and_then(|v| v.to_str().ok());
    let Some(mark) = infer_encoding(sent, got) else {
        return;
    };
    if crate::runtime::note_encoding(host, mark) {
        (log)(&format!(
            "[压缩] {host} 实测 {}, 已记入 .cache\\encoding.json",
            got.unwrap_or("identity")
        ));
    }
}
