- Robot (`ros` feature): drive a wheeled base from teleop over `cmd_vel`. Off unless
  `VANTAGE_CMD_VEL_TOPIC` is set, and it refuses to start with a topic but no
  `VANTAGE_CMD_VEL_MAX_LINEAR`/`VANTAGE_CMD_VEL_MAX_ANGULAR`. Each `Move` is clamped to
  -1..1 and scaled by the limits, published at a fixed 20 Hz from the latest command;
  one session drives at a time. `Stop`, 500 ms without a `Move`, or the end of the session
  publish zero for a second, then go silent so the base's own timeout takes over.
- Client: repeat the `Move` of a held key every 100 ms instead of relying on key
  auto-repeat. Keepalives alone no longer keep the robot driving.
