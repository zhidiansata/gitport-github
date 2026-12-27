//! 取：缓存主流程，对外唯一入口；进来的请求都已过总机缓存门与行路径限定。
//! 只服务资产与首页快照：命中即交回（首页过期删除），未命中按行拉法叫存；图片/媒体在 routes.json 归 shard，不进这里；None = 缓存不管，总机走直连。

use super::store;
use crate::server::mitm::UpstreamInfo;
use crate::server::upstream::BoxBody;
use crate::util::LogFn;
use bytes::Bytes;

/// 返回值：None = 缓存不管，总机走直连；Ok((resp, route)) = 缓存应答；Err(bail) = 最终兜底页，不再回落直连。
#[allow(clippy::too_many_arguments)]
pub(in crate::server::mitm) async fn get(
    log: &LogFn,
    req: &hyper::Request<hyper::body::Incoming>,
    out_body: &hyper::Request<BoxBody>,
    host: &str,
    path: &str,
    info: &UpstreamInfo,
    replay: &Option<Bytes>,
) -> Option<
    Result<
        (axum::response::Response<BoxBody>, &'static str),
        axum::response::Response<BoxBody>,
    >,
> {
    // 清扫按需唤起：距上次超 10 分钟才真跑一轮（见 manage.rs）。
    super::manage::sweep_if_due(log);
    // URL 表：按 host 找行（行路径限定已在总机判过）。
    if let Some(kind) = store::kind(host, path) {
        let url = format!("https://{host}{path}");
        // 表内行统一先查库存：旧版先交回顶上（不管新旧），首页过期删条目，资产命中记访问时间（见 store::take）。
        let touch = matches!(kind, store::Kind::Assets | store::Kind::Whole);
        if let Some((cached, ts)) = store::take(&url, touch) {
            match kind {
                store::Kind::Home => {
                    // 首页：索引时间戳超 7 天 = 过期 → 通知管删条目（下次随请求存新），旧版交回。
                    if store::is_expired(ts, crate::util::now_ms()) {
                        store::remove(&url);
                        (log)("[缓存] 首页快照过期, 删除条目, 下次访问随请求存新");
                    }
                }
                // 资产（Assets/Whole）：命中时间戳已在 store::take 查库前记入内存 TOUCH，由写线程批量落库，
                // 淘汰按最近访问排序（这里不再额外处理）。
                super::store::Kind::Assets | super::store::Kind::Whole => {}
            }
            let resp = store::response_from_strings(cached.status, &cached.hdrs, cached.body);
            return Some(Ok((resp, "store")));
        }
        return Some(match kind {
            store::Kind::Home => {
                // 随请求行：存不能自己拉（后台无登录态），用这次请求自己的直连响应交存门检落盘，原响应照常交回。
                let resp = match super::super::switchboard::direct_full(
                    log,
                    req,
                    out_body,
                    host,
                    path,
                    info,
                    replay,
                )
                .await
                {
                    Ok(r) => r,
                    Err(bail) => return Some(Err(bail)),
                };
                Ok((
                    store::store_home_response(&url, host, log, resp).await,
                    "direct",
                ))
            }
            store::Kind::Whole => store::serve_whole(log, host, path).await,
            store::Kind::Assets => store::serve_assets(log, req, host, path).await,
        });
    }
    None
}
