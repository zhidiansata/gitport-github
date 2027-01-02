//! 每个 URL 的一份轻量请求包：入口组装一次，本次请求生命周期内只读传递。
//! 只装本次请求固定字段；分诊结果现查，候选/游标留在解析器与机器人手里。

use super::UpstreamInfo;
use crate::base::LogFn;
use crate::server::encoding::Encoding;
use crate::resolver::RouteInfo;
use crate::robot::h2client::BoxBody;
use bytes::Bytes;

pub(super) struct Packet<'a> {
    /// 日志句柄。
    pub log: &'a LogFn,
    /// 最终 host（别名改写后）。
    pub host: String,
    /// 路径含查询串。
    pub path: String,
    /// 路由身份：路由键 + 内容域标记（入口静态查一次）。
    pub route: RouteInfo,
    /// 站点压缩标记（入口读一次设置）。
    pub encoding: Encoding,
    /// 改写好的上游请求（已定 accept-encoding）。
    pub out: hyper::Request<BoxBody>,
    /// 命中上游记录槽 (ip, id)，供风控重试精确摘通道。
    pub info: UpstreamInfo,
    /// 缓冲下来的请求体（流式为空）。
    pub replay: Option<Bytes>,
}
