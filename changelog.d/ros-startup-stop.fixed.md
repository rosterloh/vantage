- Robot: stopping it while ROS starts no longer leaves a half-made file in
  `/dev/shm` that hangs other ROS programs. A stop while the coordinator does not
  answer now shuts down cleanly.
- Robot: SIGTERM or Ctrl-C is no longer ignored when it arrives while the robot is
  busy, for one taking its telemetry sample once a second. About 3% of stops with a
  coordinator connected were lost.
