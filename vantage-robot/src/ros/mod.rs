//! Feature-gated ROS 2 bridge, the only place rclrs appears. With
//! `VANTAGE_VIDEO_SOURCE=ros` it subscribes to an image topic and feeds the
//! pipeline; otherwise it publishes the camera's raw frames as `~/image_raw` +
//! `~/camera_info`. [`state`] subscribes to the robot's own state for telemetry.
//!
//! ROS is never torn down. Fast DDS threads crash if the process runs its global
//! destructors under them, and stopping them first can deadlock or crash inside
//! Fast DDS 3.6.2. So the ROS handles are leaked and the process ends in [`exit`].

mod cmd_vel;
mod state;

use std::io::Write;
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, anyhow};
use rclrs::{
    Context, CreateBasicExecutor, Executor, IntoPrimitiveOptions, Node, Publisher, SpinOptions,
    Subscription,
};
use ros_env::sensor_msgs::msg::rmw::{CameraInfo, Image};
use rosidl_runtime_rs::Sequence;
use vantage_signalling::peer::RawFrame;
use vantage_signalling::robot_media::{FrameInput, FrameLayout, RobotMedia};

use crate::convert::{camera_info_parts, image_parts, pixel_format};
use crate::metrics::RobotMetrics;
use crate::telemetry::RobotState;

/// End the process with the status `main` would have given, skipping global
/// destructors and `atexit` handlers (see the module docs). `result` is what
/// `run` returned, or its panic, which the panic hook has already reported.
pub fn exit(result: std::thread::Result<Result<()>>) -> ! {
    let status = match result {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => {
            // Not `eprintln!`, which panics if stderr is closed.
            let _ = writeln!(std::io::stderr(), "Error: {e:?}");
            1
        }
        Err(_) => 101,
    };
    let _ = std::io::stdout().flush();
    // SAFETY: a null stream flushes every C stream (the ROS log file); `_exit`
    // has no preconditions.
    unsafe {
        libc::fflush(std::ptr::null_mut());
        libc::_exit(status)
    }
}

/// Create the node, wire it to `media` and spin it on its own thread so the
/// tokio runtime is never blocked. It runs until [`exit`]. Returns the robot state
/// to add to telemetry.
pub fn start(
    media: &Arc<RobotMedia>,
    metrics: &RobotMetrics,
    cmd_vel: Option<Arc<crate::cmd_vel::CmdVel>>,
) -> Result<RobotState> {
    let executor = Context::default_from_env()?.create_basic_executor();
    let name = std::env::var("VANTAGE_CAMERA_NODE").unwrap_or_else(|_| "vantage_camera".into());
    // Leaked, which keeps the ROS context alive even if a step below fails.
    let node = ManuallyDrop::new(executor.create_node(name.as_str())?);
    match media.frame_input() {
        Some(input) => std::mem::forget(subscribe(&node, input)?),
        None => publish(&node, media.clone(), metrics.clone())?,
    }
    let state = state::subscribe(&node)?;
    if let Some(cmd_vel) = cmd_vel {
        cmd_vel::start(&node, cmd_vel)?;
    }
    std::thread::Builder::new()
        .name("ros-spin".into())
        .spawn(move || spin(executor))?;
    Ok(state)
}

/// Spin until shutdown. A failed take is a spurious wake-up; other errors are
/// logged, not fatal, since video is not worth stopping the robot for.
fn spin(mut executor: Executor) {
    loop {
        let errors = executor.spin(SpinOptions::default());
        if errors.is_empty() {
            return;
        }
        let real: Vec<_> = errors.iter().filter(|e| !e.is_take_failed()).collect();
        if !real.is_empty() {
            tracing::warn!("ros spin: {real:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// The message's own buffer, handed to GStreamer without a copy.
struct ImageData(Image);

impl AsRef<[u8]> for ImageData {
    fn as_ref(&self) -> &[u8] {
        self.0.data.as_slice()
    }
}

fn layout(msg: &Image) -> Result<FrameLayout> {
    let encoding = msg.encoding.to_string();
    let format =
        pixel_format(&encoding).ok_or_else(|| anyhow!("unsupported encoding {encoding:?}"))?;
    Ok(FrameLayout {
        format,
        width: msg.width,
        height: msg.height,
        stride: msg.step,
    })
}

fn subscribe(node: &Node, input: FrameInput) -> Result<Subscription<Image>> {
    let topic = std::env::var("VANTAGE_ROS_IMAGE_TOPIC").unwrap_or_else(|_| "image_raw".into());
    tracing::info!("subscribing to ros images on {topic}");
    let received = AtomicU64::new(0);
    // The rmw type skips rclrs's per-element conversion. Best effort, depth 1: a
    // slow encoder skips frames instead of queueing them.
    let subscription = node.create_subscription::<Image, _>(
        topic.as_str().best_effort().keep_last(1),
        move |msg: Image| {
            let n = received.fetch_add(1, Ordering::Relaxed) + 1;
            let (w, h) = (msg.width, msg.height);
            let pushed = layout(&msg).and_then(|l| input.push(l, ImageData(msg)));
            if n == 1 || n.is_multiple_of(300) {
                match pushed {
                    Ok(()) => tracing::info!("ros image {w}x{h} (#{n})"),
                    Err(e) => tracing::warn!("ros image #{n} dropped: {e}"),
                }
            }
        },
    )?;
    Ok(subscription)
}

/// One reused message pair, so a steady stream costs one copy a frame.
struct Publishers {
    image: Publisher<Image>,
    info: Publisher<CameraInfo>,
    msgs: Mutex<(Image, CameraInfo)>,
}

/// Publish the raw (pre-encode) branch, drained once for the engine's lifetime.
fn publish(node: &Node, media: Arc<RobotMedia>, metrics: RobotMetrics) -> Result<()> {
    let frame_id = std::env::var("VANTAGE_CAMERA_FRAME_ID")
        .unwrap_or_else(|_| "camera_optical_frame".to_string());
    let (mut image, mut info) = (Image::default(), CameraInfo::default());
    image.header.frame_id = frame_id.as_str().into();
    info.header.frame_id = frame_id.as_str().into();
    // Relative (`~/`) topics so they remap/namespace. Default QoS; rmw-agnostic.
    let publishers = Publishers {
        image: node.create_publisher::<Image>("~/image_raw")?,
        info: node.create_publisher::<CameraInfo>("~/camera_info")?,
        msgs: Mutex::new((image, info)),
    };
    tokio::spawn(async move {
        let mut n: u64 = 0;
        while let Some(frame) = media.recv_raw_frame().await {
            n += 1;
            metrics.frame_published();
            let (w, h) = (frame.width, frame.height);
            match publishers.publish(frame) {
                Ok(()) => {
                    if n == 1 || n.is_multiple_of(30) {
                        tracing::info!("published ros image {w}x{h} (#{n})");
                    }
                }
                Err(e) => tracing::warn!("ros publish failed: {e}"),
            }
        }
        tracing::warn!("raw-frame drain task exited");
    });
    Ok(())
}

impl Publishers {
    /// Publish one frame as Image + CameraInfo, sharing one timestamp + frame_id.
    fn publish(&self, frame: RawFrame) -> Result<()> {
        let (sec, nanosec) = secs_nanos(frame.stamp);
        let ci = camera_info_parts(&frame); // borrow first...
        let parts = image_parts(frame); // ...then move the pixel buffer.
        let mut msgs = self.msgs.lock().unwrap();
        let (image, info) = &mut *msgs;

        image.header.stamp.sec = sec;
        image.header.stamp.nanosec = nanosec;
        image.height = parts.height;
        image.width = parts.width;
        image.encoding = parts.encoding.as_str().into();
        image.is_bigendian = parts.is_bigendian;
        image.step = parts.step;
        if image.data.as_slice().len() != parts.data.len() {
            image.data = Sequence::new(parts.data.len());
        }
        image.data.as_mut_slice().copy_from_slice(&parts.data);
        self.image.publish(&*image)?;

        info.header.stamp.sec = sec;
        info.header.stamp.nanosec = nanosec;
        info.height = ci.height;
        info.width = ci.width;
        info.distortion_model = ci.distortion_model.as_str().into();
        self.info.publish(&*info)?;
        Ok(())
    }
}

/// Wall-clock time as a ROS stamp (sec, nanosec).
pub(crate) fn secs_nanos(t: std::time::SystemTime) -> (i32, u32) {
    let d = t.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    (d.as_secs().min(i32::MAX as u64) as i32, d.subsec_nanos())
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    use tokio::sync::mpsc::error::TryRecvError;
    use tokio::time::timeout;
    use vantage_protocol::SessionId;
    use vantage_protocol::signalling::Signal;
    use vantage_signalling::peer::PeerEvent;

    use super::*;

    const CHILD: &str = "VANTAGE_ROS_LIVE_TEST_CHILD";
    const PASSED: &str = "live image check passed";
    /// Room for DDS discovery on a loaded CI runner.
    const DEADLINE: Duration = Duration::from_secs(20);

    /// The source, topic and discovery range come from the environment, which the
    /// other tests share, so the check runs in a child process with its own.
    #[test]
    fn published_image_reaches_the_encoder() {
        if std::env::var_os(CHILD).is_some() {
            return check_published_image();
        }
        let topic = format!("/vantage_live_test_{}/image", std::process::id());
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--nocapture"])
            .arg("ros::tests::published_image_reaches_the_encoder")
            .env(CHILD, "1")
            .env("VANTAGE_VIDEO_SOURCE", "ros")
            .env("VANTAGE_ROS_IMAGE_TOPIC", topic)
            .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "LOCALHOST")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // Ends at PASSED, or at end of file if the child panics or crashes first.
        let passed = BufReader::new(child.stdout.take().unwrap())
            .lines()
            .map_while(Result::ok)
            .any(|line| line.contains(PASSED));
        // Killed, not left to exit: the bridge's spin thread keeps Fast DDS running
        // during process teardown, which sometimes crashes.
        let _ = child.kill();
        let _ = child.wait();
        assert!(passed, "the child process failed; its output is above");
    }

    /// A consumer's offer waits for its first encoded buffer, so with a ROS source
    /// it is sent only once an image has gone from the topic through the encoder.
    #[tokio::main(worker_threads = 2)]
    async fn check_published_image() {
        let media = Arc::new(RobotMedia::new(&[]).unwrap());
        start(&media, &RobotMetrics::new(), None).unwrap();
        let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        let _consumer = media.add_consumer(SessionId("live".into()), tx).unwrap();

        // Never spun: publishing and graph queries don't need it.
        let executor = Context::default_from_env().unwrap().create_basic_executor();
        let node = executor.create_node("vantage_live_test").unwrap();
        let topic = std::env::var("VANTAGE_ROS_IMAGE_TOPIC").unwrap();
        let publisher = node.create_publisher::<Image>(topic.as_str()).unwrap();
        let mut tick = tokio::time::interval(Duration::from_millis(33));

        timeout(DEADLINE, async {
            while publisher.get_subscription_count().unwrap() == 0 {
                tick.tick().await;
            }
        })
        .await
        .expect("the bridge never subscribed");
        assert!(
            matches!(events.try_recv(), Err(TryRecvError::Empty)),
            "event before any image was published"
        );

        let image = Image {
            width: 64,
            height: 48,
            encoding: "rgb8".into(),
            step: 64 * 3,
            data: Sequence::new(64 * 48 * 3),
            ..Default::default()
        };
        // Repeats because the subscription is best effort.
        let sdp = timeout(DEADLINE, async {
            loop {
                tokio::select! {
                    event = events.recv() => match event.expect("consumer is alive").1 {
                        PeerEvent::LocalDescription(Signal::Offer { sdp }) => break sdp,
                        _ => continue,
                    },
                    _ = tick.tick() => publisher.publish(&image).unwrap(),
                }
            }
        })
        .await
        .expect("no published image reached the encoder");
        assert!(sdp.contains("m=video"), "{sdp}");
        println!("{PASSED}");
    }
}
