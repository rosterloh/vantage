- Robot: the software stop starts latched, so teleop is ignored after every start
  or restart of `vantage-robot` until an operator sends `Resume`. Its state is sent
  to every operator with the telemetry (`stop_latched`) and shown in the client.
  An older client does not show it, but its R key still sends `Resume`.
