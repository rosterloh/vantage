//! End-to-end SSH tunnel over a real in-process WebRTC session: a robot
//! `RobotMedia` consumer and an operator `Peer` signal each other directly, the
//! operator opens an `ssh` channel, and the robot bridges it to a local TCP echo
//! server standing in for `sshd`. Also checks the connection metrics both sides
//! report over the same session.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use vantage_protocol::SessionId;
use vantage_signalling::peer::{Peer, PeerEvent};
use vantage_signalling::robot_media::{Consumer, RobotMedia};
use vantage_signalling::tunnel::SshTunnelConfig;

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
    let (c, p, _) = connect_with_commands(media).await;
    (c, p)
}

/// `Command` channel bytes seen by the robot and by the operator.
struct CommandRx {
    robot: mpsc::UnboundedReceiver<Vec<u8>>,
    operator: mpsc::UnboundedReceiver<Vec<u8>>,
}

async fn connect_with_commands(media: &RobotMedia) -> (Arc<Consumer>, Arc<Peer>, CommandRx) {
    let (robot_cmd_tx, robot_cmd_rx) = mpsc::unbounded_channel();
    let (op_cmd_tx, op_cmd_rx) = mpsc::unbounded_channel();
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
                match ev {
                    PeerEvent::LocalDescription(sig) | PeerEvent::LocalIce(sig) => {
                        peer.handle_signal(sig).unwrap();
                    }
                    PeerEvent::Command(b) => {
                        let _ = robot_cmd_tx.send(b);
                    }
                    _ => {}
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
                    PeerEvent::Command(b) => {
                        let _ = op_cmd_tx.send(b);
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
    (
        consumer,
        peer,
        CommandRx {
            robot: robot_cmd_rx,
            operator: op_cmd_rx,
        },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ssh_channel_round_trips_bytes_through_robot_bridge() {
    let target = echo_server().await;
    let media = RobotMedia::new(&[])
        .expect("robot media builds")
        .with_ssh(Some(SshTunnelConfig {
            target,
            max_channels: 4,
        }));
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

    let mut stream = peer.open_ssh_channel().expect("ssh channel created");
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(20), stream.read(&mut buf))
        .await
        .expect("robot closes the channel within 20s")
        .expect("read succeeds");
    assert_eq!(n, 0, "a refused channel reads EOF");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_goes_on_the_reliable_channel_and_gets_its_result() {
    use vantage_protocol::{Command, CommandKind, CommandResult, ControlMsg, OperatorMsg, codec};
    let media = RobotMedia::new(&[]).expect("robot media builds");
    let (consumer, peer, mut cmds) = connect_with_commands(&media).await;

    // The command channel arrives at the operator just after the telemetry one.
    let id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            peer.send(&OperatorMsg::Teleop(ControlMsg::KeepAlive))
                .unwrap();
            if let Some(id) = peer.send(&OperatorMsg::Command(CommandKind::Stop)).unwrap() {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("command channel arrives");

    let bytes = tokio::time::timeout(Duration::from_secs(5), cmds.robot.recv())
        .await
        .expect("robot receives the command")
        .unwrap();
    let cmd: Command = codec::decode(&bytes).unwrap();
    assert_eq!((cmd.id, cmd.kind), (id, CommandKind::Stop));
    assert!(
        cmd.teleop_seq >= 1,
        "stamped with the teleop sent before it"
    );

    consumer
        .send_command_result(&CommandResult { id, result: Ok(()) })
        .unwrap();
    let bytes = tokio::time::timeout(Duration::from_secs(5), cmds.operator.recv())
        .await
        .expect("operator receives the result")
        .unwrap();
    let r: CommandResult = codec::decode(&bytes).unwrap();
    assert_eq!(r, CommandResult { id, result: Ok(()) });
}
