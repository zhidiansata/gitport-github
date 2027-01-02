use super::*;
use crate::server::pool::{
    cached_for_host, conn_pool, drop_h2_id, store_h2, H2Upstream, NEXT_ID,
};
use crate::robot::h2client::{empty_body, h2_send};
use crate::base::lock;
use std::sync::atomic::AtomicU32;

/// 用本机 duplex 构造 H2Upstream。
async fn mk_up(ip: &str) -> H2Upstream {
    let (client_io, server_io) = tokio::io::duplex(4096);
    tokio::spawn(async move {
        let _ = h2::server::handshake(server_io).await;
    });
    let (send, conn) = h2::client::handshake(client_io).await.expect("duplex 握手");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    H2Upstream::new(ip.to_string(), vec![ip.to_string()], send)
}

/// 构造回显 :authority 的活连接。
async fn live_conn(ip: &str) -> H2Upstream {
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    tokio::spawn(async move {
        let Ok(mut conn) = h2::server::handshake(server_io).await else {
            return;
        };
        while let Some(Ok((req, mut respond))) = conn.accept().await {
            let auth = req
                .uri()
                .authority()
                .map(|a| a.to_string())
                .unwrap_or_default();
            let resp = http::Response::builder()
                .status(200)
                .header("x-seen-authority", auth)
                .body(())
                .unwrap();
            if let Ok(mut send) = respond.send_response(resp, false) {
                let _ = send.send_data(Bytes::from_static(b"ok"), true);
            }
        }
    });
    let (send, conn) = h2::client::handshake(client_io).await.expect("client 握手");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    H2Upstream::new(ip.to_string(), vec![ip.to_string()], send)
}

/// 池按通道 id 存储，互不覆盖。
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn one_channel_one_slot_by_id() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let ip = "9.9.9.1";
    let first = mk_up(ip).await;
    let first_id = first.id;
    assert_eq!(store_h2(first.clone()).id, first_id, "第一条应入库");

    let second = mk_up(ip).await;
    let second_id = second.id;
    assert_eq!(store_h2(second.clone()).id, second_id, "同 IP 第二条按 id 另占一坑");
    {
        let g = lock(conn_pool());
        assert!(g.get(&first_id).is_some(), "第一条应还在池");
        assert!(g.get(&second_id).is_some(), "第二条也应入池");
        assert_eq!(g.len(), 2, "两条通道应各占一坑");
    }

    for _ in 0..4 {
        let up = cached_for_host(ip).expect("通道应在池");
        assert!(
            up.id == first_id || up.id == second_id,
            "重复取应是池里两条之一"
        );
    }
    drop_h2_id(first_id);
    drop_h2_id(second_id);
    assert!(
        cached_for_host(ip).is_none(),
        "两条都摘后应回 None 走重建"
    );
}

/// 在途计数随响应体消费或丢弃归还。
#[tokio::test]
async fn inflight_count_follows_response_body_lifecycle() {
    let ip = "9.9.4.3";
    let up = live_conn(ip).await;
    let order = std::sync::atomic::Ordering::Relaxed;
    assert_eq!(up.inflight.load(order), 0);
    let req = hyper::Request::builder()
        .method("GET")
        .uri("https://probe.example/")
        .body(empty_body())
        .unwrap();
    let resp = h2_send(&up, Some(&up.inflight), &req, &None)
        .await
        .expect("请求应成功");
    assert_eq!(up.inflight.load(order), 1, "响应体还在，槽位算占用");
    drop(resp);
    assert_eq!(up.inflight.load(order), 0, "body 丢弃后必须归还槽位");
}

/// 同 IP 通道可跨 host 复用。
#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn shared_conn_keeps_target_authority_across_hosts() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let ip = "9.9.6.1";
    let donor = live_conn(ip).await;
    let donor_id = donor.id;
    store_h2(donor);
    // 同一 IP 服务两个 host。
    for target in [
        "avatars.test-authority.githubusercontent.com",
        "raw.test-authority.githubusercontent.com",
    ] {
        let out = hyper::Request::builder()
            .method("GET")
            .uri(format!("https://{target}/u/1?s=40"))
            .body(empty_body())
            .unwrap();
        let shared = cached_for_host(ip).unwrap();
        let resp = h2_send(&shared, Some(&shared.inflight), &out, &None)
            .await
            .expect("共享连接请求应成功");
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers()
                .get("x-seen-authority")
                .and_then(|v| v.to_str().ok()),
            Some(target),
            "共享连接上 :authority 必须仍是目标 host"
        );
    }
    let _ = lock(conn_pool()).remove(&donor_id);
}

/// 通道断开后须自行从池移除。
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn conn_end_removes_itself_from_pool() {
    use std::time::Duration;

    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());

    let ip = "9.9.9.5";

    // 内存 duplex 服务端握手后 abort。
    let (client_io, server_io) = tokio::io::duplex(4096);
    let mut server = tokio::spawn(async move {
        let _ = h2::server::handshake(server_io).await;
    });
    let (send, conn) = h2::client::handshake(client_io)
        .await
        .expect("client 握手");

    let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let up = H2Upstream {
        id,
        inflight: Arc::new(AtomicU32::new(0)),
        conn: crate::robot::h2client::H2ConnHandle::new(
            ip.to_string(),
            vec![ip.to_string()],
            send.clone(),
        ),
    };
    assert_eq!(store_h2(up).id, id, "第一条应入库");

    crate::robot::h2client::spawn_h2_driver(conn, std::sync::Arc::new(tokio::sync::Notify::new()), move |_| {
        drop_h2_id(id);
    });
    // 握手完成后 abort 服务端。
    let _ = tokio::time::timeout(Duration::from_secs(1), &mut server).await;
    server.abort();

    // 等待驱动任务自摘出池。
    let mut gone = false;
    for _ in 0..100 {
        if lock(conn_pool()).get(&id).is_none() {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(gone, "连接结束后应把自己从池里摘除，该 IP 才能重新拨号");
    assert!(
        cached_for_host(ip).is_none(),
        "死连接不该还留在池里被复用"
    );
    assert!(lock(conn_pool()).get(&id).is_none(), "池里不该留这条僵尸");
    let _ = lock(conn_pool()).remove(&id);
}

/// 池内命中直接复用，不拨号。
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn get_or_build_rides_pool_channel_without_dialing() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    // IP 须在路由表候选中。
    let ip = crate::resolver::candidates("github.com")
        .expect("种子表必有 github.com 行")[0]
        .ip
        .clone();
    let mut up = mk_up(&ip).await;
    up.conn.hosts = vec!["github.com".to_string()];
    let id = up.id;
    store_h2(up);
    let log: LogFn = Arc::new(|_| {});
    let route = crate::resolver::route_info("github.com").expect("种子表必有 github.com 行");
    let (got, fresh) = crate::server::pool::get_or_build("github.com", &route, &log)
        .await
        .expect("池里有通道应直接返回");
    assert_eq!(got.id, id, "应骑池里现成的那条");
    assert!(!fresh, "骑池不算新拨，失败记账走不罚分支");
    let _ = lock(conn_pool()).remove(&id);
}

/// 使用说明的括号排除项在复用匹配中生效。
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn cached_for_host_matches_bracketed_host_rule() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    // 清场只留本次通道。
    lock(conn_pool()).clear();
    crate::resolver::install_seed_routes();
    let raw = crate::resolver::seed_db()
        .content
        .into_iter()
        .find(|k| k.contains('('))
        .expect("种子 content 应有带括号排除的通配规则");
    let mut up = mk_up("8.8.4.4").await;
    up.conn.hosts = vec![raw];
    let id = up.id;
    store_h2(up);

    // 未排除子域可复用。
    let got = cached_for_host("avatars.githubusercontent.com")
        .expect("未被排除的子域应按完整规则命中");
    assert_eq!(got.id, id, "应取到池里那条通道");

    // 被排除子域不可复用。
    let blocked = cached_for_host("render.githubusercontent.com");
    assert!(blocked.is_none(), "render 在括号排除名单里，不应命中这条通道");

    let _ = lock(conn_pool()).remove(&id);
}

/// 摘通道并作废 IP：清游标、延迟清零沉底。
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn drop_and_mark_clears_cursor_and_sinks_ip() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    // 清场复位游标与延迟。
    crate::resolver::install_seed_routes();
    let dir = std::env::temp_dir().join(format!(
        "gitport_slot_cursor_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    crate::robot::cursor_install_test(&dir, &[]);
    let route = crate::resolver::route_info("github.com").expect("路由行存在");
    let targets = crate::resolver::candidates("github.com").expect("种子表必有 github.com");
    assert!(targets.len() >= 2, "前提：github.com 至少两个候选");
    let head = targets[0].ip.clone();
    let key = route.key.clone();
    // 先驻留 head 并赋予非零延迟。
    crate::robot::cursor_note(&route, &head);
    crate::resolver::set_latency(&head, 500);
    let up = mk_up(&head).await;
    // 复用失败同样作废游标。
    crate::server::pool::drop_h2_id(up.id);
    crate::robot::mark_ip_bad(&route, &up.ip);
    assert_eq!(
        crate::robot::cursor_of(&key),
        None,
        "失败后游标应删除，下次按延迟重选"
    );
    let latency = crate::resolver::dial_targets_raw("github.com")
        .unwrap()
        .into_iter()
        .find(|n| n.ip == head)
        .unwrap()
        .latency;
    assert_eq!(latency, 0, "失败 IP 延迟应清 0 沉底");
    let _ = lock(conn_pool()).remove(&up.id);
    let _ = std::fs::remove_dir_all(&dir);
}

/// 闲置达标且无在途流的通道被巡检摘除；有在途流的不动。
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn idle_sweep_retires_only_idle_connections() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    // 服务端持续在线的一对 h2 连接。
    async fn live(ip: &str) -> (H2Upstream, crate::robot::h2client::H2Conn) {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let Ok(mut conn) = h2::server::handshake(server_io).await else {
                return;
            };
            while let Some(Ok((_req, _respond))) = conn.accept().await {}
        });
        let (send, conn) = crate::robot::h2client::h2_handshake(client_io, "test")
            .await
            .expect("duplex 握手");
        (
            H2Upstream::new(ip.to_string(), vec![ip.to_string()], send),
            conn,
        )
    }
    let order = std::sync::atomic::Ordering::Relaxed;

    // 闲置 21s、在途 0 → 一拍摘除。
    let idle_ip = "9.9.9.6";
    let (up, conn) = live(idle_ip).await;
    let id = up.id;
    store_h2(up);
    crate::robot::h2client::spawn_h2_driver(
        conn,
        std::sync::Arc::new(tokio::sync::Notify::new()),
        move |_| drop_h2_id(id),
    );
    {
        let mut g = lock(conn_pool());
        let slot = g.get_mut(&id).expect("刚入池");
        slot.last_used = crate::server::pool::now_secs() - 21;
    }
    crate::server::pool::sweep_idle();
    assert!(cached_for_host(idle_ip).is_none(), "闲置达标应被摘出池");
    assert!(lock(conn_pool()).get(&id).is_none(), "池里不该留这条");

    // 同样闲置 21s，但在途 1 → 不摘。
    let busy_ip = "9.9.9.7";
    let (up, conn) = live(busy_ip).await;
    let id = up.id;
    let inflight = up.inflight.clone();
    store_h2(up);
    crate::robot::h2client::spawn_h2_driver(
        conn,
        std::sync::Arc::new(tokio::sync::Notify::new()),
        move |_| drop_h2_id(id),
    );
    inflight.store(1, order);
    {
        let mut g = lock(conn_pool());
        let slot = g.get_mut(&id).expect("刚入池");
        slot.last_used = crate::server::pool::now_secs() - 21;
    }
    crate::server::pool::sweep_idle();
    assert!(cached_for_host(busy_ip).is_some(), "有在途流不得被回收");
    let _ = lock(conn_pool()).remove(&id);
}

// 无保活任务，连接死亡由请求结果发现。
