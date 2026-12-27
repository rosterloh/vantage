- Robot and client: closing a session while it is still gathering ICE candidates no
  longer crashes the process with GStreamer 1.28.0 to 1.28.7. Such a close now waits
  for gathering to finish, for at most 5 s.
