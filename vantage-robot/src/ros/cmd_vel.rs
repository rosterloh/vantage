//! Publishes the teleop drive as `geometry_msgs/TwistStamped` at a fixed rate,
//! from the latest command — not one message per packet. With nothing driving
//! the topic stays silent, so the base's own timeout takes over.

use std::sync::Arc;
use std::time::SystemTime;

use anyhow::Result;
use rclrs::Node;
use ros_env::geometry_msgs::msg::rmw::TwistStamped;

use crate::cmd_vel::{self, CmdVel};
use crate::ros::secs_nanos;

/// Create the publisher and publish [`CmdVel::sample`] at [`cmd_vel::PUBLISH_PERIOD`]
/// until the process ends: the latest command while driving, zero through the
/// stop window, then silence.
pub fn start(node: &Node, cmd_vel: Arc<CmdVel>) -> Result<()> {
    let topic = cmd_vel.topic().to_string();
    let publisher = node.create_publisher::<TwistStamped>(topic.as_str())?;
    tracing::info!("teleop drive publishes TwistStamped on {topic}");
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(cmd_vel::PUBLISH_PERIOD);
        let mut msg = TwistStamped::default();
        let mut publishing = false;
        loop {
            tick.tick().await;
            match cmd_vel.sample() {
                Some((linear, angular)) => {
                    let (sec, nanosec) = secs_nanos(SystemTime::now());
                    msg.header.stamp.sec = sec;
                    msg.header.stamp.nanosec = nanosec;
                    msg.twist.linear.x = linear;
                    msg.twist.angular.z = angular;
                    match publisher.publish(&msg) {
                        Ok(()) => {
                            if !publishing {
                                publishing = true;
                                tracing::info!("cmd_vel: driving {topic}");
                            }
                        }
                        Err(e) => tracing::warn!("cmd_vel publish failed: {e}"),
                    }
                }
                None => {
                    if publishing {
                        publishing = false;
                        tracing::warn!(
                            "cmd_vel: {topic} silent; the base's own timeout takes over"
                        );
                    }
                }
            }
        }
    });
    Ok(())
}
