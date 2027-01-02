<p align="center">
  <img src="docs/banners/banner-1-viewport.svg" alt="Vantage — see the robot, read the telemetry, from anywhere" width="100%">
</p>

# Vantage

Low-latency WebRTC system that lets an operator see a robot's live onboard camera
and system telemetry from anywhere (same LAN or remote), with a fleet-wide view of
how many robots are streaming and how many operators are connected. Single-language
Rust stack so message types are shared end to end with no drift.

See `openspec/` for the original specification; its
[design doc](openspec/changes/add-vantage-poc/design.md#12-as-built) lists where the
code differs. `docs/superpowers/` holds the plans and exit notes of each phase, kept as
history and not updated.

## Workspace layout

| Crate                | Kind | Responsibility |
|----------------------|------|----------------|
| `vantage-protocol`   | lib  | Shared `serde` types: signalling, telemetry (`DeviceInfo`), operator control, tunnel names, mDNS records, ICE config, and a one-place codec wrapper (JSON now, `bincode` later). |
| `vantage-signalling` | lib  | Drives a `webrtcbin` peer and the coordinator WebSocket client; shared by robot and client. |
| `vantage-observability` | lib | Shared logging + OpenTelemetry (logs/metrics/traces) init; OTLP export when configured, stderr otherwise. |
| `vantage-coordinator`| bin  | Rendezvous service (axum): robot registration + heartbeat, client discovery, SDP/ICE relay, fleet stats, ICE-server provisioning. |
| `vantage-robot`      | bin  | GStreamer pipeline, telemetry producer, tunnels and optional ROS 2 bridge; streams to clients over WebRTC. |
| `vantage-client`     | bin  | Operator console: connects to a robot, shows live stream + telemetry, sends teleop. Also the `ssh-proxy` and `tunnel` commands. UI in `vantage-client/ui/*.slint`. |

## Prerequisites

### Rust

Rust 1.95+ (`rustup` recommended).

### System dependencies — GStreamer

`vantage-signalling`, `vantage-robot`, and `vantage-client` link against system
GStreamer via `pkg-config`. The `-dev` packages provide the `gstreamer-1.0`,
`gstreamer-webrtc-1.0`, and `gstreamer-sdp-1.0` pkg-config files the Rust crates
build against; `webrtcbin` lives in plugins-bad and ICE needs the `nice` plugin.
GStreamer 1.22 or newer is required.

**Debian / Ubuntu:**

```bash
sudo apt-get install -y \
  libgstreamer1.0-dev \
  libgstreamer-plugins-base1.0-dev \
  libgstreamer-plugins-bad1.0-dev \
  gstreamer1.0-plugins-base \
  gstreamer1.0-plugins-good \
  gstreamer1.0-plugins-bad \
  gstreamer1.0-plugins-ugly \
  gstreamer1.0-libav \
  gstreamer1.0-nice \
  libnice-dev \
  libfontconfig1-dev
```

> `vantage-protocol` and `vantage-coordinator` have **no** GStreamer dependency and
> build/test without these packages. Only the media crates require them.
>
> `gstreamer1.0-plugins-ugly` provides `x264enc`, the H.264 encoder the
> `vantage-signalling` tests and the `videotestsrc`/software-encode robot pipeline
> fall back to when no hardware encoder is present. `gstreamer1.0-libav` provides
> `avdec_h264`, the client's fallback when it has no hardware decoder.
> `libfontconfig1-dev` is needed to build `vantage-client` (font rendering for the
> operator console UI).

**Raspberry Pi CSI camera (Camera Module, HQ Camera, etc.):** these run through
`libcamera`, not the legacy V4L2 stack, so `v4l2src` won't see them. Install the
libcamera GStreamer plugin and set `VANTAGE_VIDEO_SOURCE=libcamera`:

```bash
sudo apt-get install -y gstreamer1.0-libcamera
```

A USB webcam still works with the default `v4l2src` path
(`VANTAGE_VIDEO_SOURCE=camera`, `VANTAGE_CAMERA_DEVICE=/dev/videoN`).

If more than one CSI camera is attached, select one with `VANTAGE_LIBCAMERA_NAME`;
unset, `libcamerasrc` uses the first camera it detects. This must be the full
libcamera camera ID, not the sensor name (`imx708_wide` below) — run
`rpicam-hello --list-cameras` and use the path in parentheses, e.g.:

```
0 : imx708_wide [4608x2592 10-bit RGGB] (/base/axi/pcie@1000120000/rp1/i2c@88000/imx708@1a)
```

`VANTAGE_LIBCAMERA_NAME=/base/axi/pcie@1000120000/rp1/i2c@88000/imx708@1a`

**A camera already published on ROS 2** (e.g. a RealSense via `realsense2_camera`):
build with `--features ros` from a sourced Lyrical env and set
`VANTAGE_VIDEO_SOURCE=ros` and `VANTAGE_ROS_IMAGE_TOPIC` (default `image_raw`). The
robot subscribes best-effort, depth 1, and streams the topic at its own size;
`rgb8`, `bgr8`, `rgba8`, `bgra8`, `mono8`, `uyvy` (or `yuv422`) and `yuyv` (or
`yuv422_yuy2`) are accepted. Nothing else has to give up the camera.

**Publishing the camera to ROS 2:** with any other video source, a robot built with
`ros` publishes the frames it captures, before encoding, as `rgb8` on `~/image_raw`
(`/vantage_camera/image_raw` by default), with a matching `~/camera_info`. That
`camera_info` holds only the size and frame id, no calibration.

A robot built with `ros` does not say goodbye on ROS when it stops: other nodes can
list its topics for about 20 s, until DDS drops it.

`VANTAGE_MAX_FPS` caps the streamed frame rate for any source. Frames are dropped
before conversion and encoding, so a lower cap saves robot CPU as well as bandwidth.
Every source except `ros` is captured at 640x480 and at most 30 fps.

**Encoding:** the robot encodes H.264 once for all viewers, and only while someone is
watching. It uses the first encoder installed of `nvv4l2h264enc`, `nvh264enc`,
`vah264enc`, `vaapih264enc`, `qsvh264enc`, `vtenc_h264` and `x264enc`, at 1.5 Mbit/s.
If the `rtpgccbwe` element (from gst-plugins-rs) is installed, the bitrate follows the
viewer with the slowest link, between 300 and 2500 kbit/s; otherwise it is fixed.

Verify the install:

```bash
pkg-config --modversion gstreamer-webrtc-1.0   # should print a version (e.g. 1.28.2)
gst-inspect-1.0 webrtcbin                       # should print element details
```

### Runtime: STUN / TURN

The coordinator hands ICE servers to peers. A public STUN server is used by
default. For the relay path (when no direct connection is possible) a TURN server
is required: the metered.ca free tier or a self-hosted `coturn`. Only robots get
the relay (`/ice?robot=<id>`); operators get STUN only. With
`VANTAGE_TURN_SECRET` (coturn `use-auth-secret`) the coordinator mints one-hour
credentials that the robot refreshes in the background; otherwise it serves the
static `VANTAGE_TURN_USER` / `VANTAGE_TURN_PASS` pair.

See **[docs/turn-setup.md](docs/turn-setup.md)** for full metered.ca and coturn-on-a-VPS
setup, and the foundation plan for the forced-relay test.

### Runtime: network interfaces

By default the robot advertises every interface over mDNS, and both robot and
client offer ICE host candidates on every interface, including docker0, VPN and
link-local ones. Set `VANTAGE_INTERFACES` to a comma-separated list of local IP
addresses (e.g. `192.168.1.10,10.8.0.2`) to advertise only those. An invalid
entry stops the robot at startup; the client warns and uses every interface.
STUN and TURN candidates are still gathered as usual. It does not limit where the
robot's [direct listener](#direct-lan-path-auth) accepts connections.

## Build & test

```bash
# Protocol + coordinator only (no GStreamer needed):
cargo test -p vantage-protocol -p vantage-coordinator

# Everything (requires the GStreamer packages above):
cargo build --workspace
cargo test --workspace

# The ROS 2 bridge, with ROS 2 Lyrical and Rust from pixi.toml (x86-64 Linux;
# also requires the GStreamer packages above):
pixi run cargo test -p vantage-robot --features ros
```

### With mise (optional)

[`mise.toml`](mise.toml) pins `slint-lsp`, `slint-viewer` and `cargo-deb`, loads `.env`
for every binary, and wraps the commands above and below as tasks:

```bash
mise trust && mise install
mise run ci                    # fmt, clippy, test, as CI runs them
mise run test:core             # no GStreamer needed
mise run coordinator           # likewise robot, client
mise run preview               # live-preview the client UI in slint-viewer
mise run package:coordinator   # .deb, see deploy/systemd/README.md
```

## Run

```bash
# 1. Coordinator
RUST_LOG=info cargo run -p vantage-coordinator           # binds 0.0.0.0:8080

# 2. Robot (registers and waits for a client)
RUST_LOG=info VANTAGE_COORDINATOR=ws://localhost:8080 cargo run -p vantage-robot

# 3. Client (connects, shows video and telemetry)
RUST_LOG=info VANTAGE_COORDINATOR=ws://localhost:8080 cargo run -p vantage-client
```

The robot streams a test pattern unless `VANTAGE_VIDEO_SOURCE` is set.

**How they connect:**

- **The client window has no robot picker.** It dials the coordinator and the LAN (mDNS)
  at once and keeps whichever connects first. On each path it takes the first robot
  listed, in no fixed order, so with several robots online you cannot choose which.
- **`ssh-proxy` and `tunnel` take a robot id or name.** They use the LAN only if the
  coordinator cannot be reached.
- **The robot keeps redialling the coordinator**, every 5 s, if it cannot reach it or the
  link drops. It treats 20 s without a word from the coordinator as a dropped link. LAN
  clients are served meanwhile. Sessions made through the coordinator end when the link
  drops, and the [software stop](#software-stop) keeps its state.

### Coordinator environment variables

| Variable            | Default          | Purpose |
|---------------------|------------------|---------|
| `VANTAGE_BIND`      | `0.0.0.0:8080`   | Listen address. |
| `VANTAGE_TURN_URL`  | _(unset)_        | TURN server URL; when set, offered to robots only. |
| `VANTAGE_TURN_SECRET` | _(unset)_      | coturn `static-auth-secret`: mint time-limited TURN credentials. |
| `VANTAGE_TURN_USER` | _(unset)_        | Static TURN username, used when no secret is set. |
| `VANTAGE_TURN_PASS` | _(unset)_        | Static TURN credential. |
| `VANTAGE_COORDINATOR_TOKEN` | _(unset)_ | Shared bearer token (see [Security](#security) below). |

The coordinator also reads these from a `.env` in its working directory; the process
environment wins. See [.env.example](.env.example).

### Coordinator HTTP endpoints

| Route        | Returns |
|--------------|---------|
| `/healthz`   | `ok`. Never needs the token. |
| `/stats`     | `{"providers_online":1,"consumers_connected":2}`: registered robots and open viewer sessions. |
| `/ice`       | ICE servers as JSON; with `?robot=<id>` it includes the TURN relay. |
| `/ws/robot`  | Robot signalling WebSocket. |
| `/ws/client` | Client signalling WebSocket and [control lane](#control-lane-through-the-coordinator). |

### Robot environment variables

The robot and client read only their process environment, not `.env`, unless started
through [mise](#with-mise-optional).

| Variable | Default | Purpose |
|----------|---------|---------|
| `VANTAGE_COORDINATOR` | `ws://localhost:8080` | Coordinator URL, `ws://` or `wss://`. |
| `VANTAGE_COORDINATOR_TOKEN` | _(unset)_ | See [Security](#security). |
| `VANTAGE_ROBOT_ID` | `robot-1` | **Set a unique id on every robot:** a second robot with the same id replaces the first at the coordinator. |
| `VANTAGE_ROBOT_NAME` | `Atlas` | Display name; `ssh-proxy` and `tunnel` accept it too. |
| `VANTAGE_VIDEO_SOURCE` | test pattern | `camera`, `libcamera` or `ros`. Any other value gives the test pattern. |
| `VANTAGE_CAMERA_DEVICE` | `/dev/video0` | Device for `camera`. |
| `VANTAGE_LIBCAMERA_NAME` | first camera | Camera ID for `libcamera`. |
| `VANTAGE_MAX_FPS` | _(unset)_ | Frame rate cap, a whole number from 1. |
| `VANTAGE_INTERFACES` | every interface | See [network interfaces](#runtime-network-interfaces). |
| `VANTAGE_DIRECT_SECRET`, `VANTAGE_DIRECT_INSECURE` | _(unset)_ | See [Direct LAN path auth](#direct-lan-path-auth). |
| `VANTAGE_SSH_*`, `VANTAGE_TUNNELS` | _(unset)_ | See [SSH](#ssh-over-webrtc) and [port tunnels](#port-tunnels). |
| `VANTAGE_FORCE_RELAY` | _(unset)_ | `1` allows only TURN relay candidates, to [test the relay](docs/turn-setup.md#forcing-the-relay-path-in-an-end-to-end-test). |

Only with `--features ros`:

| Variable | Default | Purpose |
|----------|---------|---------|
| `VANTAGE_CAMERA_NODE` | `vantage_camera` | ROS node name. |
| `VANTAGE_ROS_IMAGE_TOPIC` | `image_raw` | Topic to stream when the source is `ros`. |
| `VANTAGE_CAMERA_FRAME_ID` | `camera_optical_frame` | Frame id on the published images. |
| `VANTAGE_ROS_{BATTERY,DIAGNOSTICS,JOINT_STATES}_TOPIC` | _(unset)_ | See [Robot state from ROS 2](#robot-state-from-ros-2). |
| `VANTAGE_CMD_VEL_TOPIC` | _(unset)_ | Drive the base from teleop; see [Driving the base](#driving-the-base-cmd-vel). |
| `VANTAGE_CMD_VEL_MAX_LINEAR`, `VANTAGE_CMD_VEL_MAX_ANGULAR` | — | Required with a topic: the base's maximum speed (m/s) and turn rate (rad/s). |

### Client environment variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `VANTAGE_COORDINATOR` | `ws://localhost:8080` | Coordinator URL, `ws://` or `wss://`. |
| `VANTAGE_COORDINATOR_TOKEN` | _(unset)_ | See [Security](#security). |
| `VANTAGE_DIRECT_SECRET` | _(unset)_ | See [Direct LAN path auth](#direct-lan-path-auth). |
| `VANTAGE_INTERFACES` | every interface | See [network interfaces](#runtime-network-interfaces). |
| `VANTAGE_HEADLESS` | _(unset)_ | `1` runs without a window and logs video, telemetry and state. |
| `VANTAGE_CONTROL` | _(unset)_ | Headless only: `move` or `keepalive`, sent every 100 ms. |
| `VANTAGE_CONTROL_RESUME` | _(unset)_ | Headless only: `1` sends one `Resume` first. |
| `VANTAGE_CONTROL_STOP_MS` | _(unset)_ | Headless only: stop sending after this long but stay connected, to test the watchdog. |

## Operator control

The robot checks each teleop command as described here. With a `cmd_vel` topic
configured it drives the base with live `Move`s
([Driving the base](#driving-the-base-cmd-vel)); otherwise it only logs them.

| Key | Sends |
|-----|-------|
| `W` / `S` | `Move` forward / reverse |
| `A` / `D` | `Move` turn left / right |
| any key released, or window focus lost | `Move` with zero speed, once |
| Space | `Stop` |
| `R` | `Resume` |

Each session carries two operator→robot data channels, and the message kind picks
the channel (`ControlMsg` in `vantage-protocol`):

- `control`, unreliable and unordered, for continuous teleop (`Move`,
  `KeepAlive`). The newest command wins and the robot's watchdog covers loss.
- `command`, reliable and ordered, for commands that need delivery and a reply.
  Each is answered with a `CommandResult` carrying the command's sequence number.
  `Stop` (Space in the client) sets the [software stop](#software-stop) and
  `Resume` (R) clears it. Teleop the sender sent before the stop is discarded
  even if it arrives after.

The robot drops a command sent on `control` and teleop sent on `command`. It also drops
teleop that arrives out of order or more than 500 ms late.

Every 100 ms the client repeats the `Move` of a held movement key, or sends a
`KeepAlive` when none is held. After 500 ms without either, the robot's watchdog puts
that session in a safe state; the next fresh message ends it. A `KeepAlive` does not
keep an earlier `Move` going: after 500 ms without a `Move` the robot stops driving.

The client sends only keys pressed after the `command` channel opened. A `Resume` or
movement key pressed earlier is dropped, and the client says it was not sent; a
movement key still held when the channel opens does nothing until it is released
and pressed again. An early `Stop` is the exception: it is sent as soon as the
channel opens. If the connection fails or ends first, the client says the `Stop`
was not sent.

### Driving the base (cmd_vel)

With `--features ros` and `VANTAGE_CMD_VEL_TOPIC` set, `vantage-robot` drives a
wheeled base that takes plain `geometry_msgs/TwistStamped`. It is off unless a
topic is configured, and refuses to start if a topic is set but
`VANTAGE_CMD_VEL_MAX_LINEAR` / `VANTAGE_CMD_VEL_MAX_ANGULAR` are missing or
invalid: a drive without known limits would drive unbounded.

- Each `Move` carries -1..1: it is clamped to that range and scaled by the
  limits, so `Move{1, 0}` under a 0.6 m/s limit publishes 0.6 m/s. Non-finite
  values are refused, never published.
- The latest command is published at a fixed 20 Hz, not one message per packet.
- One driver at a time: the first session to move takes the drive, and another
  session's `Move` is refused while it is held.
- `Move`'s positive `angular` turns right; it is published negated, because ROS
  (REP 103) has positive `angular.z` turn left.
- On `Stop`, 500 ms without a `Move` from the driver, or the end of its session
  for any reason, the robot frees the drive and publishes zero for one second,
  then goes silent, so the base's own command timeout takes over.
  Killing `vantage-robot` leaves the topic silent as well.

Like the [software stop](#software-stop), this is not a safety device: it does
nothing if the robot, the network or the computer is down, and the base still
needs its own command timeout and a hardware e-stop. If the base has a velocity
mux input, point the topic at that instead of straight to the base.

### Software stop

While the software stop is latched, `vantage-robot` ignores teleop from every
operator on every path.

- **It starts latched.** After `vantage-robot` starts or restarts, teleop is
  ignored until an operator sends `Resume`.
- **Any connected operator can `Resume`**, including after another operator's
  `Stop`.
- **Every operator sees it.** The robot sends `stop_latched` with its telemetry,
  once a second and at once on a change. The client shows whether teleop is
  ignored, and "unknown" when the field is missing (an older robot) or telemetry
  has stopped. Unknown never means "not stopped".

Limits:

- **It is not a safety device.** It does nothing if `vantage-robot`, the network
  or the computer is down. The robot still needs a hardware e-stop.
- **It only blocks teleop sent through vantage.** Nothing else on the robot hears
  it, so motion commanded by any other node or controller continues.
- **A successful `CommandResult` means the stop is latched**, not that the robot
  has stopped moving. Vantage does not measure motion.

The headless client (`VANTAGE_HEADLESS=1`, `VANTAGE_CONTROL=move`) logs the same
state; set `VANTAGE_CONTROL_RESUME=1` to make it send one `Resume` before its
moves. It sends nothing until the `command` channel is open.

### Control lane through the coordinator

A script, CI job or agent can send commands and read telemetry without WebRTC,
over the client WebSocket (`/ws/client`, JSON):

```json
{"type":"command","robot":"robot-1","id":1,"cmd":"stop"}
{"type":"command","robot":"robot-1","id":2,"cmd":"resume"}
{"type":"subscribe_telemetry","robot":"robot-1"}
```

The coordinator relays them to the robot, which runs commands through the same
dispatcher as the `command` channel and answers with
`{"type":"command_result","robot":"robot-1","result":{"id":1,"result":{"Ok":null}}}`.
Telemetry arrives as `{"type":"telemetry","robot":...,"info":{...}}` once a second
and when the [software stop](#software-stop) changes. `info.stop_latched` is `true`
or `false`; missing or `null` means unknown. An older coordinator drops newer
fields, so upgrade it too. A refused or malformed message is answered with
`{"type":"error","message":"..."}`, and `{"type":"robot_disconnected","robot":"robot-1"}`
means the robot has gone.

**Send something at least every 20 s**, such as a WebSocket ping: the coordinator closes
a connection it hears nothing from, even one that is receiving telemetry.

Teleop is not available on the lane, but its `stop` and `resume`
apply to every operator's teleop. The lane is refused unless
`VANTAGE_COORDINATOR_TOKEN` is set.

## Robot state from ROS 2

A robot built with `--features ros` can add its own state to the telemetry shown
beside the video. Each topic is off until its variable names one (a robot built
without `ros` logs a warning and ignores them):

| Variable (robot) | Topic type | Shown | Stale after |
|------------------|------------|-------|-------------|
| `VANTAGE_ROS_BATTERY_TOPIC` | `sensor_msgs/BatteryState` | charge, voltage, charging or not | 30 s |
| `VANTAGE_ROS_DIAGNOSTICS_TOPIC` | `diagnostic_msgs/DiagnosticArray` | worst level, and the names of anything not OK | 5 s |
| `VANTAGE_ROS_JOINT_STATES_TOPIC` | `sensor_msgs/JointState` | position by joint name, in radians or metres | 3 s |

- **Once a second.** The robot keeps only the newest message on each topic and sends
  a summary of it with the telemetry.
- **Every value shows its age**, counted from when the robot received the message,
  not from its header stamp. The client greys out a value past the limit above, and
  all of them when telemetry stops. A topic with no message yet says "nothing
  received yet".
- **Unmeasured values are unknown**, never zero. That includes a charge outside the
  0 to 1 that `BatteryState` defines: a driver that sends 0 to 100 shows no charge.
- **Use an aggregated diagnostics topic**, normally `/diagnostics_agg`. Several nodes
  publish on `/diagnostics`, each with only its own components, and only the newest
  message is shown, so one node's OK would replace another's error. Likewise, joint
  states need a topic whose messages list every joint.
- **Diagnostic levels** rank OK, WARN, STALE, ERROR. An unknown level counts as ERROR.
- **A fault is listed and counted once.** An aggregator also reports every group, so
  `/Arm` is left out when something under it, such as `/Arm/motor`, explains its
  level: an entry at least as severe, or a STALE one if the group is only an ERROR
  because part of it is stale. A group that is missing items it expects (`num_items`)
  always stays, as nothing else shows that. The worst level covers every entry, so it
  can be ERROR when the only fault listed is STALE.
- **Names and lists from other nodes are cut**: names to 64 characters, diagnostics
  to the 16 most severe entries and joints to the first 32. The client says how many
  are left out. A diagnostics path starting with `/` keeps its end, other names their
  start.
- **The headless client** logs the battery, diagnostics and joints summaries at `info`
  and the entries under them at `debug`.
- On the [control lane](#control-lane-through-the-coordinator) the same data is in
  `info.battery`, `info.diagnostics` and `info.joints`, missing or `null` when the
  topic is not set up.

## SSH over WebRTC

Operators can SSH into a robot through the same WebRTC session that carries video
and telemetry, so `ssh`, `scp`, `rsync` and VS Code Remote work from anywhere the
client can reach the robot (coordinator + STUN/TURN, or the mDNS LAN path).

SSH is one of the robot's [port tunnels](#port-tunnels), named `ssh`. Each SSH
connection gets its own reliable, ordered data channel labelled `ssh` (an alias
for `tunnel:ssh`). The robot bridges it to its own `sshd`; the client exposes it to OpenSSH as a
`ProxyCommand`. SSH runs end to end, so authentication and encryption are plain
OpenSSH: robot host keys, your user keys, `known_hosts`.

**Robot** — off by default:

| Variable                   | Default        | Purpose |
|----------------------------|----------------|---------|
| `VANTAGE_SSH_ENABLE`       | _(unset)_      | `1` adds an `ssh` tunnel and advertises the `ssh` and `tunnel:ssh` capabilities. |
| `VANTAGE_SSH_TARGET`       | `127.0.0.1:22` | Where tunnelled connections go. Fixed by the robot; operators cannot choose a destination. |
| `VANTAGE_SSH_MAX_CHANNELS` | `4`            | Concurrent SSH connections allowed per operator session. |

**Operator** — add to `~/.ssh/config` (with `VANTAGE_COORDINATOR` and, if set,
`VANTAGE_COORDINATOR_TOKEN` in the environment):

```
Host robot-*
  ProxyCommand vantage-client ssh-proxy %h
```

then `ssh robot-1` (the host name is matched against the robot id or name). The
proxy runs headless and logs only to stderr. Closing the WebRTC session drops
every SSH connection that rode on it.

**Hardening:**

- Keep strict host key checking on and distribute robot host keys (or an SSH CA)
  out of band. DTLS fingerprints travel through the coordinator in SDP, so the
  coordinator, or anyone holding its token, could intercept the WebRTC layer; the
  SSH host key check is what detects that.
- Use key-only auth (`PasswordAuthentication no`) and no root login. Binding
  `sshd` to loopback makes the data channel the only way in.
- `sshd` sees every tunnelled connection as coming from `127.0.0.1`; the robot logs
  the Vantage session id with each SSH channel open and close instead.
- Bulk copies share the link with video. On thin or TURN-relayed links, expect
  `scp` to lower video quality.

## Port tunnels

Beyond SSH, a robot can expose other local TCP services (a web UI, Foxglove
bridge, Prometheus, a debugger) over the same WebRTC session. Each one is a named
entry in an allowlist the robot holds; the operator asks for a tunnel by name and
the robot connects to the target it has configured for that name.

**Robot** — `VANTAGE_TUNNELS` is a JSON array; unset or `[]` means no tunnels:

```sh
VANTAGE_TUNNELS='[
  {"name": "foxglove", "target": "127.0.0.1:8765", "max_channels": 2},
  {"name": "web",      "target": "127.0.0.1:8080", "connect_timeout_ms": 2000}
]'
```

| Field                | Default | Meaning |
|----------------------|---------|---------|
| `name`               | —       | `a-z`, `0-9`, `-`, `_`. Channel label and capability are `tunnel:<name>`. |
| `target`             | —       | `host:port` the robot connects each tunnel channel to. |
| `max_channels`       | `4`     | Concurrent connections to this tunnel per operator session. |
| `connect_timeout_ms` | `5000`  | How long the robot waits for the TCP connect to `target`. |

`VANTAGE_SSH_*` adds an entry named `ssh` to the same list. Defining `ssh` in both
places, a duplicate or invalid name, a target without a port, unknown fields or a
zero cap/timeout stop the robot at startup instead of being ignored. The exception is
`VANTAGE_SSH_MAX_CHANNELS`: zero or an invalid number means the default. The robot
advertises `tunnel:<name>` for each entry in `RobotInfo::capabilities`.

**Operator:**

```sh
vantage-client tunnel robot-1 foxglove:8765 web:8080
```

listens on `127.0.0.1:8765` and `127.0.0.1:8080`; each accepted TCP connection
gets its own `tunnel:<name>` data channel to the robot. Through the
coordinator it refuses names the robot does not advertise. On the LAN path it cannot
check, and the robot closes each connection to an unknown name instead. It exits when
the WebRTC session ends, dropping every connection that rode on it. Port `0` picks a free port and prints it.

**Security model:**

- **Fixed targets.** The operator sends only a name; the address comes from the
  robot's own config. A channel cannot name a host or port, so the robot is not
  a pivot into its LAN.
- **Opt-in.** Nothing is tunnelled until the robot's environment allowlists it.
  A channel with an unknown name, or any other label, is closed at once and
  logged with the session id.
- **Per-session caps.** Each tunnel's `max_channels` is counted separately per
  operator session, so one busy tunnel cannot use up another's budget. Over the
  cap, the new channel is closed and logged.
- **No added auth.** A tunnel is reachable by anyone who can open a WebRTC
  session to the robot. Only allowlist services that authenticate on their own
  (like `sshd`) or that you are happy to expose to every operator. Bind them to
  loopback so the tunnel is the only way in.
- The client listens on loopback only. Other users on the operator's machine can
  still connect to those ports while the tunnel runs.

## Security

### Bearer-token auth

Set `VANTAGE_COORDINATOR_TOKEN` to require `Authorization: Bearer <token>` on every
coordinator route except `/healthz` (WS upgrades, `/ice`, `/stats`). Generate one
with `openssl rand -hex 32`. The robot and client read the same variable from
their own process environment and present it on the WS handshake and the `/ice`
fetch — no separate configuration needed on those binaries. Token comparison is
constant-time to avoid timing side-channels.

Leaving the token unset runs the coordinator **open**: any peer can register as a
robot, enumerate the fleet, open sessions, and fetch TURN credentials. The
coordinator logs a warning at startup in this case. See
[.env.example](.env.example) for setup, including a note on rotating TURN
credentials that were ever served by an unauthenticated `/ice` endpoint.

The coordinator serves plain HTTP and `ws://` only, so the token and the signalling are
readable on the network. Outside a trusted network, put it behind a TLS reverse proxy
and set `VANTAGE_COORDINATOR=wss://...` on robots and clients.

### Direct LAN path auth

The mDNS LAN fast path skips the coordinator, so the robot checks callers itself.
Set the same secret on the robot and on each operator's client:

| Variable                  | Where           | Purpose |
|---------------------------|-----------------|---------|
| `VANTAGE_DIRECT_SECRET`   | robot, client   | Shared secret. The client sends it as `Authorization: Bearer <secret>` on the direct WS upgrade; the robot compares it in constant time. |
| `VANTAGE_DIRECT_INSECURE` | robot           | `1` runs the direct path with no secret. Only for an isolated bench network. |

Generate a secret with `openssl rand -hex 32`. A missing or wrong secret gets
`401` on the upgrade, before the robot creates a peer, so no teleop, command or
tunnel channel can open. The robot logs the caller's address, never the secret.

**Unset by default means off.** With no `VANTAGE_DIRECT_SECRET` and no
`VANTAGE_DIRECT_INSECURE=1`, the robot opens no direct listener and sends no mDNS
advert. It logs a warning and serves only the coordinator path.

The listener takes a random TCP port on every interface, advertised over mDNS, so a
firewall on the robot must allow it.

Limits:

- The direct socket is plain `ws://`, so the secret crosses the LAN unencrypted
  on every dial. Anyone who can sniff that network can capture and replay it.
  Treat it as a guard against casual access, not against an attacker on the LAN.
- One secret per robot is shared by all operators: rotating it means updating
  every client, and the robot cannot tell operators apart.

### DoS hardening

- **Message size cap** — WS messages/frames are capped at 64 KiB
  (`MAX_WS_MESSAGE_BYTES`); signalling payloads are a few KB, so anything larger
  is rejected at the transport level.
- **Bounded outbound queues** — each peer's outbound channel holds at most 256
  messages (`OUTBOUND_QUEUE_DEPTH`). A slow reader gets messages dropped with a
  warning log instead of growing coordinator memory without bound.
- **Idle-connection reaping** — a peer socket with no inbound frame for 20s
  (`PEER_IDLE_TIMEOUT`, well above the 5s robot heartbeat and client ping) is treated
  as dead and torn down, freeing its registry/session/peer entries. A robot whose
  heartbeats stop leaves the robot list after 15s.

## Changelog

Each pull request adds a fragment to `changelog.d/` instead of editing
`CHANGELOG.md`; see `changelog.d/README.md`.

## Observability (OpenTelemetry → Grafana)

All three binaries emit structured **logs**, **metrics**, and **traces** through
`vantage-observability`. Export is opt-in: set `OTEL_EXPORTER_OTLP_ENDPOINT` to an
OTLP/gRPC collector and the process ships all three signals there; leave it unset
and behaviour is unchanged (plain `RUST_LOG` logging on stderr, no exporter).

```bash
# Export to a local collector / Grafana Alloy on the default OTLP gRPC port.
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
RUST_LOG=info VANTAGE_COORDINATOR=ws://localhost:8080 cargo run -p vantage-robot
```

Point `OTEL_EXPORTER_OTLP_ENDPOINT` at Grafana Alloy or the OpenTelemetry Collector —
from there traces land in Tempo, logs in Loki, and metrics in Prometheus/Mimir. **Use
`http://`:** the binaries are built without TLS for OTLP, so they cannot export straight
to Grafana Cloud. With an `https://` endpoint they log an error and run without export.
These standard OTLP variables apply:

| Variable                      | Purpose |
|-------------------------------|---------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP/gRPC endpoint; **presence enables export** (e.g. `http://localhost:4317`). |
| `OTEL_EXPORTER_OTLP_HEADERS`  | Extra headers, e.g. `Authorization=Basic%20<base64>` for a collector that needs auth. |
| `OTEL_RESOURCE_ATTRIBUTES`    | Extra resource attributes, e.g. `host.name=robot-1` to tell robots apart. |
| `OTEL_SERVICE_NAME`           | Override the `service.name` (defaults to `vantage-<binary>`). |

Main metrics: `vantage.robot.{cpu_percent,mem_used_mb,mem_total_mb,uptime_s,temperature_celsius,frames_published}`,
`vantage.coordinator.{robots_online,sessions_active}`,
`vantage.client.{frames_received,telemetry_received}`. Connection timing and stream
quality metrics are listed in
[docs/observability](docs/observability/README.md#connection-and-stream-metrics).

For a ready-to-run Grafana Cloud setup — an OpenTelemetry Collector config and an
importable dashboard — see **[docs/observability/](docs/observability/)**.
