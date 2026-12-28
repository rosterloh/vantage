- An `https://` OTLP endpoint, which is not supported, no longer crashes the coordinator
  and robot at startup: they log an error and run without export.
- `OTEL_SERVICE_NAME` now overrides the reported service name.
