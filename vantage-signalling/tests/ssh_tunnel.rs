//! End-to-end tunnels over a real in-process WebRTC session: a robot
//! `RobotMedia` consumer and an operator `Peer` signal each other directly, the
//! operator opens an `ssh` or `tunnel:<name>` channel, and the robot bridges it to
//! a local TCP echo server standing in for `sshd` or another service. Also checks the connection metrics both sides
//! report over the same session.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use vantage_protocol::SessionId;
use vantage_signalling::peer::{Peer, PeerEvent};
use vantage_signalling::robot_media::{Consumer, RobotMedia};
use vantage_signalling::tunnel::{TunnelConfig, TunnelEndpoint};

/// A TCP echo server; returns its address.
async fn echo_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (mut r, mut w) = sock.split();
                let _ = tokio::io::copy(&mut r, &mut w).await;
            });
        }
    });
    addr
}

/// Connect a robot consumer and an operator peer, relaying signalling between
/// them in the background. Resolves once the operator's telemetry channel is open
/// (the SCTP association is up).
async fn connect(media: &RobotMedia) -> (Arc<Consumer>, Arc<Peer>) {
    let (robot_tx, mut robot_rx) = mpsc::unbounded_channel();
    let consumer = media
        .add_consumer(SessionId("ssh-test".into()), robot_tx)
        .expect("consumer builds");
    let peer = Arc::new(Peer::new(&[]).expect("peer builds"));

    // Robot -> operator signalling.
    {
        let peer = peer.clone();
        tokio::spawn(async move {
            while let Some((_, ev)) = robot_rx.recv().await {
                if let PeerEvent::LocalDescription(sig) | PeerEvent::LocalIce(sig) = ev {
                    peer.handle_signal(sig).unwrap();
                }
            }
        });
    }
    // Frames are irrelevant here; drain so the decode queue never backs up.
    {
        let peer = peer.clone();
        tokio::spawn(async move { while peer.recv_frame().await.is_some() {} });
    }

    // Operator -> robot signalling, until the data channel opens.
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let (to_robot_tx, mut to_robot_rx) = mpsc::unbounded_channel();
    {
        let peer = peer.clone();
        tokio::spawn(async move {
            while let Some(ev) = peer.recv_event().await {
                match ev {
                    PeerEvent::LocalDescription(sig) | PeerEvent::LocalIce(sig) => {
                        let _ = to_robot_tx.send(sig);
                    }
                    PeerEvent::DataChannelOpen => {
                        let _ = open_tx.send(());
                    }
                    _ => {}
                }
            }
        });
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                Some(sig) = to_robot_rx.recv() => consumer.handle_signal(sig).unwrap(),
                Some(()) = open_rx.recv() => break,
            }
        }
    })
    .await
    .expect("data channel opens within 20s");
    // Keep relaying late ICE candidates for the rest of the test.
    let consumer = Arc::new(consumer);
    {
        let c = consumer.clone();
        tokio::spawn(async move {
            while let Some(sig) = to_robot_rx.recv().await {
                let _ = c.handle_signal(sig);
            }
        });
    }
    (consumer, peer)
}

/// Robot media accepting exactly `endpoints`.
fn media_with(endpoints: Vec<TunnelEndpoint>) -> RobotMedia {
    RobotMedia::new(&[])
        .expect("robot media builds")
        .with_tunnels(TunnelConfig::new(endpoints).expect("valid tunnel config"))
}

/// Write `payload` and read it back through an echoing tunnel.
async fn assert_echoes(stream: tokio::io::DuplexStream, payload: Vec<u8>) {
    let (mut rd, mut wr) = tokio::io::split(stream);
    let expected = payload.clone();
    let writer = tokio::spawn(async move {
        wr.write_all(&payload).await.unwrap();
        wr
    });
    let mut got = vec![0u8; expected.len()];
    tokio::time::timeout(Duration::from_secs(20), rd.read_exact(&mut got))
        .await
        .expect("echo returns within 20s")
        .expect("read echoed bytes");
    assert!(got == expected, "echoed bytes differ from what was sent");
    drop(writer.await.unwrap());
}

/// A refused channel reads EOF.
async fn assert_refused(mut stream: tokio::io::DuplexStream) {
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(20), stream.read(&mut buf))
        .await
        .expect("robot closes the channel within 20s")
        .expect("read succeeds");
    assert_eq!(n, 0, "a refused channel reads EOF");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ssh_channel_round_trips_bytes_through_robot_bridge() {
    let target = echo_server().await;
    let media = media_with(vec![TunnelEndpoint::new("ssh", target)]);
    let (_consumer, peer) = connect(&media).await;

    let stream = peer.open_ssh_channel().expect("ssh channel created");
    let (mut rd, mut wr) = tokio::io::split(stream);

    // Large enough to cross the 16 KiB chunk size many times over.
    let payload: Vec<u8> = (0..512 * 1024u32).map(|i| (i % 251) as u8).collect();
    let expected = payload.clone();
    let writer = tokio::spawn(async move {
        wr.write_all(&payload).await.unwrap();
        wr
    });
    let mut got = vec![0u8; expected.len()];
    tokio::time::timeout(Duration::from_secs(20), rd.read_exact(&mut got))
        .await
        .expect("echo returns within 20s")
        .expect("read echoed bytes");
    assert!(got == expected, "echoed bytes differ from what was sent");
    drop(writer.await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ssh_channel_is_refused_when_disabled() {
    let media = RobotMedia::new(&[]).expect("robot media builds");
    let (_consumer, peer) = connect(&media).await;

    assert_refused(peer.open_ssh_channel().expect("ssh channel created")).await;
    assert_refused(peer.open_tunnel_channel("ssh").expect("channel created")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_tunnels_reach_their_own_targets_and_others_are_refused() {
    let (web, ssh) = (echo_server().await, echo_server().await);
    let media = media_with(vec![
        TunnelEndpoint::new("web", web),
        TunnelEndpoint::new("ssh", ssh),
    ]);
    let (_consumer, peer) = connect(&media).await;

    assert_echoes(
        peer.open_tunnel_channel("web").unwrap(),
        b"GET / HTTP/1.0\r\n\r\n".to_vec(),
    )
    .await;
    // `tunnel:ssh` and the legacy `ssh` label reach the same endpoint.
    assert_echoes(
        peer.open_tunnel_channel("ssh").unwrap(),
        b"SSH-2.0-a".to_vec(),
    )
    .await;
    assert_echoes(peer.open_ssh_channel().unwrap(), b"SSH-2.0-b".to_vec()).await;
    // Not allowlisted: closed at once. The session itself stays usable.
    assert_refused(peer.open_tunnel_channel("db").unwrap()).await;
    assert_echoes(
        peer.open_tunnel_channel("web").unwrap(),
        b"still up".to_vec(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn channel_cap_applies_per_endpoint() {
    let (one, other) = (echo_server().await, echo_server().await);
    let mut capped = TunnelEndpoint::new("one", one);
    capped.max_channels = 1;
    let media = media_with(vec![capped, TunnelEndpoint::new("other", other)]);
    let (_consumer, peer) = connect(&media).await;

    let first = peer.open_tunnel_channel("one").unwrap();
    let (mut rd, mut wr) = tokio::io::split(first);
    wr.write_all(b"hold").await.unwrap();
    let mut buf = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(20), rd.read_exact(&mut buf))
        .await
        .expect("first channel echoes")
        .unwrap();

    // `one` is at its cap of 1; `other` is unaffected.
    assert_refused(peer.open_tunnel_channel("one").unwrap()).await;
    assert_echoes(peer.open_tunnel_channel("other").unwrap(), b"free".to_vec()).await;
}

/// The operator reuses a closed channel's stream id at once, while the robot may
/// still be closing its side. The new channel must not land on the old one (#91).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tunnel_opened_while_robot_is_still_closing_the_last_one_works() {
    let media = media_with(vec![TunnelEndpoint::new("web", echo_server().await)]);
    let (consumer, peer) = connect(&media).await;

    // Stats callbacks run on webrtcbin's own thread, which also finishes closes:
    // keep it busy so the reopened channel always arrives first.
    let (tick_tx, mut tick_rx) = mpsc::unbounded_channel();
    tick_tx.send(()).unwrap();
    let busy = tokio::spawn(async move {
        while tick_rx.recv().await.is_some() {
            let tick_tx = tick_tx.clone();
            consumer.sample_rtp_stats(move |_| {
                std::thread::sleep(Duration::from_millis(20));
                let _ = tick_tx.send(());
            });
        }
    });
    for _ in 0..3 {
        assert_refused(peer.open_tunnel_channel("db").unwrap()).await;
        assert_echoes(peer.open_tunnel_channel("web").unwrap(), b"next".to_vec()).await;
    }
    busy.abort();
}

/// Hold every data channel ack for `delay`, in this whole process. webrtcbin logs
/// just before it sends one, which is the only place to get in between.
fn delay_acks(delay: Duration) {
    use gstreamer as gst;
    gst::init().unwrap();
    gst::log::remove_default_log_function();
    gst::log::set_threshold_for_name("webrtcdatachannel", gst::DebugLevel::Info);
    gst::log::add_log_function(move |_, _, _, _, _, _, message| {
        if message.get().is_some_and(|m| *m == *"Sending channel ack") {
            std::thread::sleep(delay);
        }
    });
}

/// An unreachable target makes the robot close a channel moments after accepting
/// it. That must not beat webrtcbin's ack, or the stream id is lost (#91).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tunnels_work_after_an_unreachable_target() {
    delay_acks(Duration::from_millis(20));
    let dead = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().to_string()
    };
    let media = media_with(vec![
        TunnelEndpoint::new("dead", dead),
        TunnelEndpoint::new("web", echo_server().await),
    ]);
    let (_consumer, peer) = connect(&media).await;
    for _ in 0..5 {
        assert_refused(peer.open_tunnel_channel("dead").unwrap()).await;
        assert_echoes(peer.open_tunnel_channel("web").unwrap(), b"next".to_vec()).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selected_candidate_types_are_reported_once_connected() {
    let media = RobotMedia::new(&[]).expect("robot media builds");
    let (_consumer, peer) = connect(&media).await;
    // In-process loopback: both ends can only be host candidates.
    let types = peer.selected_candidate_types().await;
    assert_eq!(types, Some(("host".into(), "host".into())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_reports_checkpoints_and_rtp_stats() {
    let media = RobotMedia::new(&[]).expect("robot media builds");
    let (consumer, peer) = connect(&media).await;

    assert!(
        peer.wait_first_frame(Duration::from_secs(10)).await,
        "first frame decoded within 10s"
    );
    let m = peer.marks();
    let (ice, dtls, frame) = (
        m.ice_connected.expect("ice mark"),
        m.dtls_connected.expect("dtls mark"),
        m.first_frame.expect("first frame mark"),
    );
    assert!(ice <= dtls && dtls <= frame, "{m:?}");

    // RTCP receiver reports go out every few seconds; give the robot one.
    let robot = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let (tx, rx) = tokio::sync::oneshot::channel();
            consumer.sample_rtp_stats(move |s| {
                let _ = tx.send(s);
            });
            if let Ok(s) = rx.await
                && s.rtt_s.is_some()
            {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("robot sees an RTT within 15s");
    assert!(robot.bytes > 0, "{robot:?}");
    let client = peer.rtp_stats().await.expect("client stats");
    assert!(client.bytes > 0, "{client:?}");
}
