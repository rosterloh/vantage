//! `VANTAGE_INTERFACES` restricts the ICE host candidates a robot consumer
//! offers. Its own test binary, since it sets a process-wide env var.

use std::time::Duration;

use tokio::sync::mpsc;
use vantage_protocol::SessionId;
use vantage_protocol::signalling::Signal;
use vantage_signalling::peer::PeerEvent;
use vantage_signalling::robot_media::RobotMedia;

#[tokio::test]
async fn ice_host_candidates_use_only_listed_addresses() {
    // SAFETY: set before any GStreamer or ICE thread starts; nothing else in
    // this binary reads the environment concurrently.
    unsafe { std::env::set_var("VANTAGE_INTERFACES", "127.0.0.1") };

    let media = RobotMedia::new(&[]).expect("robot media builds");
    let (tx, mut rx) = mpsc::unbounded_channel();
    let _consumer = media
        .add_consumer(SessionId("iface-test".into()), tx)
        .expect("consumer builds");

    let mut candidates = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some((_, ev)) = rx.recv().await {
            // An empty candidate marks the end of gathering.
            if let PeerEvent::LocalIce(Signal::Ice { candidate, .. }) = ev
                && !candidate.is_empty()
            {
                candidates.push(candidate);
            }
        }
    })
    .await;

    assert!(!candidates.is_empty(), "no ICE candidates gathered");
    for c in &candidates {
        // candidate:<foundation> <component> <proto> <priority> <address> ...
        let addr = c.split_whitespace().nth(4).unwrap_or_default();
        assert_eq!(addr, "127.0.0.1", "unexpected candidate {c}");
    }
}
