- Robot: stopping it while ROS starts no longer leaves a half-made file in
  `/dev/shm` that hangs other ROS programs. A stop while the coordinator does not
  answer now shuts down cleanly.
