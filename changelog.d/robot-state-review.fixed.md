- Robot (`ros` feature): a fault on `/diagnostics_agg` is listed and counted once, not
  again for every group above it. A group missing items it expects is always listed.
  A long diagnostics path keeps its component name.
- Robot: a build without `ros` warns at startup about `VANTAGE_ROS_*_TOPIC` robot-state
  settings it ignores.
- Client: headless mode logs single faults and joints at `debug`; the battery,
  diagnostics and joints summaries stay at `info`.
