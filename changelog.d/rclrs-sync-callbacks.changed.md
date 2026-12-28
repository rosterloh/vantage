- Robot (`ros` feature): update the pinned rclrs. ROS callbacks now run in place
  and a wake-up only runs what is ready, which cuts the overhead per message.
