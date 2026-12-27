- Robot: a build with `ros` no longer crashes at random when it stops. It now ends
  without tearing ROS down, so other ROS nodes can list its topics for about 20 s
  after it has gone.
