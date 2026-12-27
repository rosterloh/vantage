- Client: a `Resume` or movement key pressed while still connecting is no longer
  sent once connected; the client says it was not sent. An early `Stop` is still
  sent, now as soon as the command channel opens instead of after the first video
  frame, and the client says so if it could not be sent.
