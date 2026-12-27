//! Robot-side media engine: ONE pipeline that captures and H.264-encodes the
//! camera exactly once, then fans the encoded RTP out via `rtptee` to one
//! `webrtcbin` per connected client (`Consumer`). The raw pre-encode branch
//! (RawFrame) is unchanged from 4a and feeds the ROS bridge. An external source
//! (`VANTAGE_VIDEO_SOURCE=ros`) is fed through `FrameInput` and has no raw branch:
//! its frames already came from ROS.

use anyhow::{Context, Result};
use gstreamer as gst;
use gstreamer::glib;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use gstreamer_rtp::prelude::*;
use gstreamer_video as gst_video;
use gstreamer_video::prelude::*;
use gstreamer_webrtc as gst_webrtc;
use tokio::sync::mpsc;
use vantage_protocol::SessionId;
use vantage_protocol::signalling::{IceServer, Signal};

use crate::peer::{
    PeerEvent, RawFrame, close_webrtcbin, configure_ice, create_offer, parse_sdp,
    wire_data_channel, wire_inbound, wire_local_ice,
};
use crate::tunnel::{self, SessionTunnels, TunnelConfig};

/// Each live consumer's latest GCC estimate (bit/s, 0 = none yet). The shared
/// encoder runs at the lowest, so no consumer's link is overdriven (#68).
type Estimates =
    std::sync::Arc<std::sync::Mutex<Vec<std::sync::Arc<std::sync::atomic::AtomicU32>>>>;

/// Live tunnel tasks for one consumer; aborted when the consumer is removed.
type Tunnels = std::sync::Arc<std::sync::Mutex<SessionTunnels>>;

/// The single shared capture/encode engine. Owns the pipeline, the `rtptee`
/// fan-out point, and the raw pre-encode frame channel. Built (and PLAYed) once
/// at robot startup; each connecting client adds a `Consumer` tapped off `rtptee`.
pub struct RobotMedia {
    pipeline: gst::Pipeline,
    rtptee: gst::Element,
    enc: gst::Element,
    /// Gates the encoder: closed while nobody is watching, so an unwatched robot
    /// spends no CPU encoding (the raw/ROS branch keeps flowing).
    valve: gst::Element,
    /// Connected consumers; the lock also orders valve open/close with the count.
    viewers: std::sync::Mutex<usize>,
    estimates: Estimates,
    /// Swapped by the robot's credential refresher; each new consumer reads the latest.
    ice_servers: std::sync::Mutex<Vec<IceServer>>,
    raw_frames_rx: tokio::sync::Mutex<mpsc::Receiver<RawFrame>>,
    /// Set when the host pushes the frames (`VANTAGE_VIDEO_SOURCE=ros`).
    input: Option<FrameInput>,
    /// Tunnel allowlist; empty (the default) closes every operator-created channel.
    tunnels: std::sync::Arc<TunnelConfig>,
}

impl RobotMedia {
    pub fn new(ice_servers: &[IceServer]) -> Result<Self> {
        let kind = std::env::var("VANTAGE_VIDEO_SOURCE").unwrap_or_else(|_| "test".into());
        let max_fps = std::env::var("VANTAGE_MAX_FPS")
            .ok()
            .map(|v| parse_max_fps(&v))
            .transpose()?;
        Self::with_source(ice_servers, &kind, max_fps)
    }

    fn with_source(ice_servers: &[IceServer], kind: &str, max_fps: Option<u32>) -> Result<Self> {
        gst::init()?;
        let pipeline = gst::Pipeline::new();

        // source → videoconvert → I420 caps(640x480@30) → tee  (verbatim from 4a)
        let source = build_source(kind)?;
        let input = source
            .clone()
            .downcast::<gst_app::AppSrc>()
            .ok()
            .map(FrameInput::new);
        // Drops frames right after the source, so a capped rate saves conversion and
        // encoding too, not just bandwidth.
        let rate = max_fps
            .map(|n| {
                tracing::info!("video rate capped at {n} fps");
                gst::ElementFactory::make("videorate")
                    .property("drop-only", true)
                    .property("max-rate", i32::try_from(n)?)
                    .build()
                    .context("videorate")
            })
            .transpose()?;
        let srcconvert = gst::ElementFactory::make("videoconvert").build()?;
        // Force I420 (4:2:0): cameras often negotiate YUYV (4:2:2), which x264enc
        // baseline rejects. I420 also converts cleanly to RGB on the raw branch.
        let mut caps = gst::Caps::builder("video/x-raw").field("format", "I420");
        // Device sources negotiate 640x480@30 at the camera. An external source keeps
        // the publisher's size and rate: scaling would cost CPU and distort 16:9.
        let fps = if input.is_none() {
            caps = caps.field("width", 640i32).field("height", 480i32);
            Some(max_fps.map_or(30, |n| n.min(30)))
        } else {
            // videorate passes variable-rate (0/1) input through unless asked for a rate.
            max_fps
        };
        if let Some(fps) = fps {
            caps = caps.field("framerate", gst::Fraction::new(i32::try_from(fps)?, 1));
        }
        let srccaps = gst::ElementFactory::make("capsfilter")
            .property("caps", caps.build())
            .build()?;
        let tee = gst::ElementFactory::make("tee").name("t").build()?;

        // encode branch: tee → queue(leaky) → encoder(ONCE) → h264parse → rtph264pay → rtpcaps → rtptee
        let equeue = gst::ElementFactory::make("queue")
            .property_from_str("leaky", "downstream")
            .build()?;
        let valve = gst::ElementFactory::make("valve")
            .property("drop", true)
            // Keep caps/segment flowing so the encoder is negotiated when it opens.
            .property_from_str("drop-mode", "forward-sticky-events")
            .build()?;
        let enc = crate::encoder::make_h264_encoder()?; // built exactly once
        let parse = gst::ElementFactory::make("h264parse").build()?;
        let pay = gst::ElementFactory::make("rtph264pay")
            .property("config-interval", -1i32)
            .property("pt", 96u32)
            .build()?;

        // Advertise transport-cc via RTP header extension so the SDP contains
        // `transport-cc` and the client returns TWCC feedback.
        // Set ext-id=3 (valid one-byte range 1-14) before add-extension; the
        // default u32::MAX fails the element's internal assertion.
        if let Ok(twcc_ext) = gst::ElementFactory::make("rtphdrexttwcc").build() {
            let ext = twcc_ext
                .clone()
                .dynamic_cast::<gstreamer_rtp::RTPHeaderExtension>()
                .expect("rtphdrexttwcc is an RTPHeaderExtension");
            ext.set_id(3);
            pay.emit_by_name::<()>("add-extension", &[&twcc_ext]);
            tracing::info!("transport-cc RTP header extension added to payloader (ext-id=3)");
        } else {
            tracing::warn!("rtphdrexttwcc not found — transport-cc disabled");
        }
        let rtpcaps = gst::ElementFactory::make("capsfilter")
            .property(
                "caps",
                gst::Caps::builder("application/x-rtp")
                    .field("media", "video")
                    .field("encoding-name", "H264")
                    .field("payload", 96i32)
                    .build(),
            )
            .build()?;
        let rtptee = gst::ElementFactory::make("tee")
            .name("rtptee")
            // engine keeps running with zero consumers attached
            .property("allow-not-linked", true)
            .build()?;

        // raw branch: tee → queue → videoconvert → RGB appsink → RawFrame  (verbatim from 4a)
        let (raw_tx, raw_frames_rx) = mpsc::channel::<RawFrame>(crate::peer::FRAME_QUEUE_DEPTH);

        pipeline.add_many([
            &source,
            &srcconvert,
            &srccaps,
            &tee,
            &equeue,
            &valve,
            &enc,
            &parse,
            &pay,
            &rtpcaps,
            &rtptee,
        ])?;
        let mut head = vec![&source];
        if let Some(rate) = &rate {
            pipeline.add(rate)?;
            head.push(rate);
        }
        head.extend([&srcconvert, &srccaps, &tee]);
        gst::Element::link_many(head)?;
        gst::Element::link_many([&equeue, &valve, &enc, &parse, &pay, &rtpcaps, &rtptee])?;
        link_tee(&tee, &equeue)?;
        // Without the raw branch raw_tx drops here, so recv_raw_frame returns None.
        if input.is_none() {
            let (rqueue, rconvert, rawsink_el) = build_raw_branch(&raw_tx)?;
            pipeline.add_many([&rqueue, &rconvert, &rawsink_el])?;
            gst::Element::link_many([&rqueue, &rconvert, &rawsink_el])?;
            link_tee(&tee, &rqueue)?;
        }

        pipeline.set_state(gst::State::Playing)?;

        Ok(Self {
            pipeline,
            rtptee,
            enc,
            valve,
            viewers: std::sync::Mutex::new(0),
            estimates: Estimates::default(),
            ice_servers: std::sync::Mutex::new(ice_servers.to_vec()),
            raw_frames_rx: tokio::sync::Mutex::new(raw_frames_rx),
            input,
            tunnels: Default::default(),
        })
    }

    /// Replace the ICE servers (e.g. refreshed TURN credentials) for consumers added
    /// from now on; live sessions keep the ones they were built with.
    pub fn set_ice_servers(&self, ice_servers: Vec<IceServer>) {
        *self.ice_servers.lock().unwrap() = ice_servers;
    }

    /// Accept operator-created `tunnel:<name>` channels (and the legacy `ssh`)
    /// for the endpoints in `cfg`, bridging each to that endpoint's fixed target.
    pub fn with_tunnels(mut self, cfg: TunnelConfig) -> Self {
        self.tunnels = std::sync::Arc::new(cfg);
        self
    }

    /// Add a per-session consumer: request an `rtptee` src pad, add `queue → webrtcbin`
    /// for this session, create its telemetry data channel and trigger the offer.
    ///
    /// `events_tx` is the robot loop's shared, session-tagged channel; this consumer's
    /// `PeerEvent`s are forwarded onto it tagged with `session` so one loop can select
    /// over all consumers.
    pub fn add_consumer(
        &self,
        session: SessionId,
        events_tx: mpsc::UnboundedSender<(SessionId, PeerEvent)>,
    ) -> Result<Consumer> {
        // Per-consumer channel; a forwarder tags each event with the session id and
        // pushes it onto the shared loop channel.
        let (tx, mut rx) = mpsc::unbounded_channel::<PeerEvent>();
        let forwarder = {
            let events_tx = events_tx.clone();
            let session = session.clone();
            tokio::spawn(async move {
                while let Some(ev) = rx.recv().await {
                    if events_tx.send((session.clone(), ev)).is_err() {
                        break;
                    }
                }
            })
        };

        let webrtcbin = gst::ElementFactory::make("webrtcbin")
            // Unique per consumer: teardown runs asynchronously, so a reconnecting
            // session can add its new webrtcbin before the old one has left the bin.
            .name(format!("wrb-{}-{}", session.0, next_consumer_id()))
            .property("bundle-policy", gst_webrtc::WebRTCBundlePolicy::MaxBundle)
            .build()
            .context("webrtcbin missing — install gst-plugins-bad")?;
        configure_ice(&webrtcbin, &self.ice_servers.lock().unwrap());
        wire_local_ice(&webrtcbin, &tx);
        let queue = gst::ElementFactory::make("queue")
            .property_from_str("leaky", "downstream")
            .build()?;

        self.pipeline.add_many([&queue, &webrtcbin])?;
        queue.sync_state_with_parent()?;
        webrtcbin.sync_state_with_parent()?;

        // queue → webrtcbin (sendonly video)
        let qsrc = queue.static_pad("src").context("queue has no src pad")?;
        let wsink = webrtcbin
            .request_pad_simple("sink_%u")
            .context("webrtcbin refused a sink pad")?;
        qsrc.link(&wsink)?;
        let transceiver =
            webrtcbin.emit_by_name::<gst_webrtc::WebRTCRTPTransceiver>("get-transceiver", &[&0i32]);
        transceiver.set_property(
            "direction",
            gst_webrtc::WebRTCRTPTransceiverDirection::Sendonly,
        );

        // transport-cc adaptive bitrate: attach rtpgccbwe as an aux sender so
        // the encoder bitrate tracks the lowest GCC estimate across consumers.
        //
        // GUARD: check for factory availability BEFORE connecting the signal.
        // request-aux-sender REQUIRES a non-None GstElement return; returning None
        // panics in GLib's closure marshaller. So we only connect when the factory
        // is confirmed present. On this host rtpgccbwe is absent → log once, skip.
        let gcc_bps = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        self.estimates.lock().unwrap().push(gcc_bps.clone());
        if gst::ElementFactory::find("rtpgccbwe").is_some() {
            let enc_weak = self.enc.downgrade();
            let gcc_bps = gcc_bps.clone();
            let estimates = self.estimates.clone();
            webrtcbin.connect("request-aux-sender", false, move |_vals| {
                let gcc = match gst::ElementFactory::make("rtpgccbwe").build() {
                    Ok(g) => g,
                    Err(_) => {
                        // Factory was found but build failed — unexpected; log and
                        // fall through. We can't return None here, but this path is
                        // unreachable if the factory-find guard above passed.
                        tracing::error!("rtpgccbwe build failed after factory found");
                        return Some(
                            gst::ElementFactory::make("identity")
                                .build()
                                .unwrap()
                                .to_value(),
                        );
                    }
                };
                let enc_weak = enc_weak.clone();
                let gcc_bps = gcc_bps.clone();
                let estimates = estimates.clone();
                gcc.connect("notify::estimated-bitrate", false, move |args| {
                    let gcc_el = args[0].get::<gst::Element>().ok()?;
                    let bps: u32 = gcc_el.property("estimated-bitrate");
                    gcc_bps.store(bps, std::sync::atomic::Ordering::Relaxed);
                    if let Some(enc) = enc_weak.upgrade() {
                        apply_lowest_estimate(&enc, &estimates);
                    }
                    None
                });
                tracing::info!("rtpgccbwe attached — adaptive bitrate active");
                Some(gcc.to_value())
            });
        } else {
            tracing::warn!("rtpgccbwe absent — static bitrate (adaptive bitrate host-deferred)");
        }

        // telemetry data channel + offer  (robot is offerer, reusing peer.rs glue)
        let dc = webrtcbin
            .emit_by_name_with_values(
                "create-data-channel",
                &["telemetry".to_value(), None::<gst::Structure>.to_value()],
            )
            .context("create-data-channel returned no value")?
            .get::<gst_webrtc::WebRTCDataChannel>()
            .context("create-data-channel returned null")?;
        wire_data_channel(&dc, &tx);

        // Reserve the operator→robot control channel in the SAME negotiation (day-one
        // bidirectional, no renegotiation). Unreliable/unordered (latest-command-wins);
        // inbound teleop arrives as PeerEvent::Control and is gated by the watchdog.
        let control_dc = webrtcbin
            .emit_by_name_with_values(
                "create-data-channel",
                &[
                    vantage_protocol::CONTROL_LABEL.to_value(),
                    control_dc_options().to_value(),
                ],
            )
            .context("create-data-channel(control) returned no value")?
            .get::<gst_webrtc::WebRTCDataChannel>()
            .context("create-data-channel(control) returned null")?;
        wire_inbound(&control_dc, &tx, PeerEvent::Control);

        // Reliable, ordered command channel (#70): commands in, results out.
        let command_dc = webrtcbin
            .emit_by_name_with_values(
                "create-data-channel",
                &[
                    vantage_protocol::COMMAND_LABEL.to_value(),
                    None::<gst::Structure>.to_value(),
                ],
            )
            .context("create-data-channel(command) returned no value")?
            .get::<gst_webrtc::WebRTCDataChannel>()
            .context("create-data-channel(command) returned null")?;
        wire_inbound(&command_dc, &tx, PeerEvent::Command);

        // Operator-created channels (tunnels) arrive here; anything else is closed.
        let tunnels = Tunnels::default();
        wire_operator_channels(&webrtcbin, &session, self.tunnels.clone(), &tunnels);

        // Offer on the first buffer pushed to webrtcbin, not on `on-negotiation-needed`:
        // that can fire before the sink pad has caps, giving an offer with no m-lines
        // that is never redone (#49). The queue's src probe runs after its sticky caps
        // were delivered. Installed before the tap is linked: webrtcbin blocks the first
        // buffer until connected, so a missed one is never followed by another.
        let bin = webrtcbin.downgrade();
        let offer_tx = tx.clone();
        qsrc.add_probe(
            gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
            move |_, _| {
                if let Some(bin) = bin.upgrade() {
                    create_offer(&bin, &offer_tx);
                }
                gst::PadProbeReturn::Remove
            },
        );

        // rtptee → queue  (the encode-once tap for THIS consumer)
        let rtptee_pad = self
            .rtptee
            .request_pad_simple("src_%u")
            .context("rtptee has no src pad")?;
        let qsink = queue.static_pad("sink").context("queue has no sink pad")?;
        rtptee_pad.link(&qsink)?;
        self.set_viewers(|n| n + 1);

        // Force a keyframe so the new viewer gets an IDR immediately instead of
        // waiting up to ~1 s for the periodic IDR (key-int-max=30 @30fps).
        // Send the event upstream from the encoder's src pad — more reliable than
        // the rtptee pad for x264enc, which handles it at its output.
        let fku = gstreamer_video::UpstreamForceKeyUnitEvent::builder()
            .all_headers(true)
            .build();
        let enc_src = self.enc.static_pad("src");
        let sent = enc_src.as_ref().is_some_and(|p| p.send_event(fku));
        if !sent {
            tracing::warn!("force-key-unit not handled (new viewer waits for periodic IDR)");
        } else {
            tracing::debug!("force-key-unit sent to encoder for new consumer {session}");
        }

        Ok(Consumer {
            session,
            webrtcbin,
            queue,
            rtptee_pad,
            data_channel: std::sync::Mutex::new(Some(dc)),
            command_channel: command_dc,
            forwarder,
            tunnels,
            gcc_bps,
        })
    }

    /// Tear down a consumer via an IDLE pad probe: it fires when the `rtptee` src
    /// pad feeding this consumer is not mid-buffer, so the unlink is safe on a
    /// PLAYING pipeline. The state changes then run on their own thread, never on
    /// the caller's (the robot's event loop) or a streaming thread.
    ///
    /// `webrtcbin` goes to Null before `queue`: until the transport is up,
    /// `webrtcbin` blocks incoming buffers, so the queue's streaming thread can be
    /// parked mid-push holding its pad's stream lock. Stopping the queue first would
    /// wait on that lock forever (#49); deactivating `webrtcbin` first flushes the
    /// push and releases it.
    pub fn remove_consumer(&self, consumer: Consumer) {
        let Consumer {
            session,
            webrtcbin,
            queue,
            rtptee_pad,
            forwarder,
            tunnels,
            gcc_bps,
            ..
        } = consumer;
        tracing::info!("removing consumer {session}");
        self.set_viewers(|n| n.saturating_sub(1));
        // Its estimate no longer holds the encoder down.
        self.estimates
            .lock()
            .unwrap()
            .retain(|e| !std::sync::Arc::ptr_eq(e, &gcc_bps));
        apply_lowest_estimate(&self.enc, &self.estimates);
        forwarder.abort();
        // Drop every tunnelled connection riding on this session.
        tunnels.lock().unwrap().abort_all();
        let pipeline = self.pipeline.clone();
        let rtptee = self.rtptee.clone();

        rtptee_pad
            .clone()
            .add_probe(gst::PadProbeType::IDLE, move |pad, _info| {
                tracing::debug!("consumer teardown probe fired");
                // 1. unlink rtptee → queue, and release the request pad so rtptee
                //    stops producing for it (allow-not-linked=true means zero
                //    consumers does not error the engine)
                if let Some(qsink) = queue.static_pad("sink") {
                    let _ = pad.unlink(&qsink);
                }
                rtptee.release_request_pad(pad);
                // 2. stop and remove the branch off-thread, webrtcbin first (see above)
                let (pipeline, queue, webrtcbin) =
                    (pipeline.clone(), queue.clone(), webrtcbin.clone());
                let session = session.clone();
                std::thread::spawn(move || {
                    close_webrtcbin(&webrtcbin);
                    let _ = queue.set_state(gst::State::Null);
                    let _ = pipeline.remove_many([&queue, &webrtcbin]);
                    tracing::debug!("consumer {session} torn down");
                });
                gst::PadProbeReturn::Remove
            });
    }

    /// Update the viewer count and open the encoder valve iff anyone is watching.
    fn set_viewers(&self, f: impl FnOnce(usize) -> usize) {
        let mut n = self.viewers.lock().unwrap();
        *n = f(*n);
        self.valve.set_property("drop", *n == 0);
    }

    /// The host-fed input when `VANTAGE_VIDEO_SOURCE=ros`, else `None`.
    pub fn frame_input(&self) -> Option<FrameInput> {
        self.input.clone()
    }

    /// Await the next raw camera frame (RGB888) from the pre-encode tee branch.
    /// `None` at once for an external source, which has no raw branch.
    pub async fn recv_raw_frame(&self) -> Option<RawFrame> {
        self.raw_frames_rx.lock().await.recv().await
    }

    /// Set the pipeline to Null, releasing the camera device and encoder threads.
    /// Blocks for up to 5 s while a session is still gathering ICE candidates, so call
    /// it off the async runtime. Sessions past that stage are closed at once.
    pub fn shutdown(&self) {
        // One thread each, so a slow close does not hold up the others.
        std::thread::scope(|scope| {
            for el in self.pipeline.children() {
                if el.factory().is_some_and(|f| f.name() == "webrtcbin") {
                    scope.spawn(move || close_webrtcbin(&el));
                }
            }
        });
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

/// `VANTAGE_MAX_FPS`: a whole number of frames per second, at least 1.
fn parse_max_fps(value: &str) -> Result<u32> {
    let n: u32 = value
        .trim()
        .parse()
        .with_context(|| format!("VANTAGE_MAX_FPS={value:?} is not a whole number"))?;
    anyhow::ensure!(n > 0, "VANTAGE_MAX_FPS must be at least 1");
    Ok(n)
}

/// Packed, single-plane pixel layouts `FrameInput` accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PixelFormat {
    Rgb,
    Bgr,
    Rgba,
    Bgra,
    Gray8,
    Yuy2,
    Uyvy,
}

impl PixelFormat {
    pub fn bytes_per_pixel(self) -> u32 {
        match self {
            Self::Gray8 => 1,
            Self::Yuy2 | Self::Uyvy => 2,
            Self::Rgb | Self::Bgr => 3,
            Self::Rgba | Self::Bgra => 4,
        }
    }

    fn video_format(self) -> gst_video::VideoFormat {
        use gst_video::VideoFormat as F;
        match self {
            Self::Rgb => F::Rgb,
            Self::Bgr => F::Bgr,
            Self::Rgba => F::Rgba,
            Self::Bgra => F::Bgra,
            Self::Gray8 => F::Gray8,
            Self::Yuy2 => F::Yuy2,
            Self::Uyvy => F::Uyvy,
        }
    }
}

/// Geometry of one pushed frame. `stride` is bytes per row (ROS `step`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameLayout {
    pub format: PixelFormat,
    pub width: u32,
    pub height: u32,
    pub stride: u32,
}

impl FrameLayout {
    /// Bytes a frame with this layout must hold. Checked before the pipeline reads
    /// `height` rows of `stride` bytes from data it did not produce.
    fn required_len(&self) -> Result<usize> {
        anyhow::ensure!(
            self.width > 0 && self.height > 0,
            "empty frame {}x{}",
            self.width,
            self.height
        );
        let row = u64::from(self.width) * u64::from(self.format.bytes_per_pixel());
        anyhow::ensure!(
            u64::from(self.stride) >= row,
            "stride {} shorter than a {}-byte row",
            self.stride,
            row
        );
        Ok(usize::try_from(
            u64::from(self.stride) * u64::from(self.height),
        )?)
    }
}

/// Pushes host-owned frames into the pipeline (`VANTAGE_VIDEO_SOURCE=ros`).
/// Cheap to clone; push from any thread.
#[derive(Clone)]
pub struct FrameInput {
    src: gst_app::AppSrc,
    layout: std::sync::Arc<std::sync::Mutex<Option<FrameLayout>>>,
}

impl FrameInput {
    fn new(src: gst_app::AppSrc) -> Self {
        Self {
            src,
            layout: Default::default(),
        }
    }

    /// Push one frame without copying it: the buffer owns `data` until the pipeline
    /// is done with it. Never blocks; a backed-up pipeline drops its oldest frame.
    pub fn push<T: AsRef<[u8]> + Send + 'static>(
        &self,
        layout: FrameLayout,
        data: T,
    ) -> Result<()> {
        let need = layout.required_len()?;
        let have = data.as_ref().len();
        anyhow::ensure!(
            have >= need,
            "{}x{} frame with stride {} needs {need} bytes, got {have}",
            layout.width,
            layout.height,
            layout.stride
        );
        let format = layout.format.video_format();
        {
            let mut last = self.layout.lock().unwrap();
            if *last != Some(layout) {
                // 0/1: variable rate; buffers carry arrival timestamps (do-timestamp).
                let info = gst_video::VideoInfo::builder(format, layout.width, layout.height)
                    .fps(gst::Fraction::new(0, 1))
                    .build()?;
                self.src.set_caps(Some(&info.to_caps()?));
                *last = Some(layout);
            }
        }
        let mut buffer = gst::Buffer::from_slice(data);
        // The publisher's row stride, which can differ from GStreamer's default padding.
        gst_video::VideoMeta::add_full(
            buffer.get_mut().expect("new buffer is writable"),
            gst_video::VideoFrameFlags::empty(),
            format,
            layout.width,
            layout.height,
            &[0],
            &[i32::try_from(layout.stride)?],
        )?;
        self.src.push_buffer(buffer)?;
        Ok(())
    }
}

/// Set the shared encoder's bitrate from the lowest live GCC estimate. No-op
/// until some consumer has an estimate.
fn apply_lowest_estimate(enc: &gst::Element, estimates: &Estimates) {
    let lowest = lowest_estimate(
        estimates
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.load(std::sync::atomic::Ordering::Relaxed)),
    );
    let Some(bps) = lowest else { return };
    let unit = enc
        .factory()
        .map(|f| crate::encoder::bitrate_unit(f.name().as_str()))
        .unwrap_or(crate::encoder::BitrateUnit::Kbps);
    // Clamp to 300–2500 kbit/s, then scale to the encoder's unit.
    let kbps = (bps / 1000).clamp(300, 2500);
    let value = match unit {
        crate::encoder::BitrateUnit::Kbps => kbps,
        crate::encoder::BitrateUnit::Bps => kbps.saturating_mul(1000),
    };
    enc.set_property("bitrate", value);
    tracing::debug!("adaptive bitrate: {value} ({unit:?}) from lowest estimate {bps} bit/s");
}

/// Lowest non-zero estimate; 0 means that consumer has none yet.
fn lowest_estimate(estimates: impl Iterator<Item = u32>) -> Option<u32> {
    estimates.filter(|&b| b > 0).min()
}

/// Monotonic suffix for consumer element names (see `add_consumer`).
fn next_consumer_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// One connected client: a `webrtcbin` fed by a `queue` tapped off `rtptee`, plus
/// the telemetry data channel. Scoped to a single `rtptee` branch; events flow
/// through the shared session-tagged channel installed in `add_consumer`.
pub struct Consumer {
    pub session: SessionId,
    webrtcbin: gst::Element,
    queue: gst::Element,
    rtptee_pad: gst::Pad,
    data_channel: std::sync::Mutex<Option<gst_webrtc::WebRTCDataChannel>>,
    command_channel: gst_webrtc::WebRTCDataChannel,
    forwarder: tokio::task::JoinHandle<()>,
    tunnels: Tunnels,
    gcc_bps: std::sync::Arc<std::sync::atomic::AtomicU32>,
}

/// Options for the `control` data channel: unreliable + unordered so a lost or late
/// teleop command never head-of-line-blocks the next (latest-command-wins). Safety
/// comes from the robot's disconnect watchdog, not retransmission.
fn control_dc_options() -> gst::Structure {
    gst::Structure::builder("config")
        .field("ordered", false)
        .field("max-retransmits", 0i32)
        .build()
}

/// Longest a webrtcbin thread waits for an operator channel's ack or close. Both
/// threads carry teleop, so this stays below the robot's 500 ms control watchdog.
const CHANNEL_STEP_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(400);

/// Tracks the operator's channels to order two steps webrtcbin leaves racing. Losing
/// either race strands a channel on its stream id, and the next one the operator
/// opens on that id is matched to it and hangs (#91).
#[derive(Default)]
struct OperatorChannels {
    /// Stream id -> whether our ack has gone out; absent once webrtcbin dropped it.
    acked: std::sync::Mutex<std::collections::HashMap<i32, bool>>,
    changed: std::sync::Condvar,
}

impl OperatorChannels {
    fn watch(webrtcbin: &gst::Element) -> std::sync::Arc<Self> {
        let channels = std::sync::Arc::new(Self::default());

        let this = channels.clone();
        webrtcbin.connect("prepare-data-channel", false, move |vals| {
            let dc = vals[1].get::<gst_webrtc::WebRTCDataChannel>().unwrap();
            let is_local = vals[2].get::<bool>().unwrap();
            if !is_local {
                this.track(&dc);
            }
            None
        });

        // The operator may reuse an id once it has sent its half of the close, but
        // webrtcbin drops our channel later, on its own thread. sctpdec removes the
        // stream's pad on the thread that would deliver the next open: hold it there.
        let this = channels.clone();
        let bin = webrtcbin
            .downcast_ref::<gst::Bin>()
            .expect("webrtcbin is a bin");
        bin.connect_element_added(move |_, el| {
            if el.factory().is_none_or(|f| f.name() != "sctpdec") {
                return;
            }
            let this = this.clone();
            el.connect_pad_removed(move |sctpdec, pad| {
                // Teardown removes the pads too, and then no close follows.
                if sctpdec.pending_state() != gst::State::VoidPending {
                    return;
                }
                let name = pad.name();
                if let Some(id) = name.strip_prefix("src_").and_then(|n| n.parse().ok())
                    && !this.wait_until(id, |acked| acked.is_none())
                {
                    tracing::warn!("operator channel {id} did not finish closing");
                }
            });
        });
        channels
    }

    fn track(self: &std::sync::Arc<Self>, dc: &gst_webrtc::WebRTCDataChannel) {
        self.acked.lock().unwrap().insert(dc.id(), false);
        // The ack is the first thing sent on the channel, and this fires as it leaves.
        let this = self.clone();
        dc.connect_buffered_amount_notify(move |dc| {
            if let Some(acked) = this.acked.lock().unwrap().get_mut(&dc.id()) {
                *acked = true;
            }
            this.changed.notify_all();
        });
        // Emitted after webrtcbin has dropped the channel.
        let this = self.clone();
        dc.connect_on_close(move |dc| {
            this.acked.lock().unwrap().remove(&dc.id());
            this.changed.notify_all();
        });
    }

    /// Wait for the ack: closing first makes webrtcbin fail to send it, and the
    /// channel then never finishes closing.
    fn wait_acked(&self, id: i32) {
        if !self.wait_until(id, |acked| acked != Some(false)) {
            tracing::warn!("operator channel {id} not acked");
        }
    }

    /// Block until `done` accepts the channel's state; false if it timed out.
    fn wait_until(&self, id: i32, done: impl Fn(Option<bool>) -> bool) -> bool {
        let channels = self.acked.lock().unwrap();
        let (_channels, wait) = self
            .changed
            .wait_timeout_while(channels, CHANNEL_STEP_TIMEOUT, |c| {
                !done(c.get(&id).copied())
            })
            .unwrap();
        !wait.timed_out()
    }
}

/// Handle channels the operator creates on this session. Only reliable, ordered
/// channels naming an allowlisted tunnel (`tunnel:<name>`, or the legacy `ssh`)
/// are accepted, and only while that endpoint is under its per-session channel
/// cap; each one is bridged to the endpoint's configured target (never a
/// destination the operator chooses). Everything else is closed and logged.
fn wire_operator_channels(
    webrtcbin: &gst::Element,
    session: &SessionId,
    cfg: std::sync::Arc<TunnelConfig>,
    tunnels: &Tunnels,
) {
    // Captured now: `on-data-channel` fires on a GStreamer thread with no runtime.
    let rt = match tokio::runtime::Handle::try_current() {
        Ok(rt) => Some(rt),
        Err(_) if cfg.is_empty() => None,
        Err(_) => {
            tracing::warn!("no tokio runtime for {session}; tunnels unavailable");
            None
        }
    };
    let session = session.clone();
    let tunnels = tunnels.clone();
    let channels = OperatorChannels::watch(webrtcbin);
    webrtcbin.connect("on-data-channel", false, move |vals| {
        let dc = vals[1].get::<gst_webrtc::WebRTCDataChannel>().unwrap();
        channels.wait_acked(dc.id());
        let label = dc.label().map(|l| l.to_string()).unwrap_or_default();
        let Some(rt) = &rt else {
            tracing::warn!("closing operator channel '{label}' from {session}: tunnels disabled");
            dc.close();
            return None;
        };
        let Some(ep) = cfg.endpoint_for_label(&label) else {
            tracing::warn!("closing operator channel '{label}' from {session}: not an allowed tunnel");
            tunnel::refuse(dc, rt);
            return None;
        };
        let name = &ep.name;
        if !tunnel::is_reliable_ordered(&dc) {
            tracing::warn!("closing unreliable/unordered tunnel '{name}' channel from {session}");
            tunnel::refuse(dc, rt);
            return None;
        }
        let id = dc.id();
        let started = tunnels.lock().unwrap().try_spawn(ep, rt, || {
            let (stream, pump) = tunnel::attach(dc.clone(), rt);
            let (name, target, timeout) = (name.clone(), ep.target.clone(), ep.connect_timeout);
            let session = session.clone();
            tracing::info!("tunnel '{name}' channel {id} opened by {session} -> {target}");
            async move {
                match tunnel::bridge_to_tcp(stream, &target, timeout).await {
                    Ok((sent, received)) => tracing::info!(
                        "tunnel '{name}' channel {id} for {session} closed ({sent} B to robot, {received} B to operator)"
                    ),
                    Err(e) => tracing::warn!("tunnel '{name}' channel {id} for {session} ended: {e}"),
                }
                let _ = pump.await;
            }
        });
        if !started {
            tracing::warn!(
                "closing tunnel '{name}' channel from {session}: limit of {} reached",
                ep.max_channels
            );
            tunnel::refuse(dc, rt);
        }
        None
    });
}

impl Consumer {
    /// Apply a Signal received from this client (only Answer + Ice arrive at the robot).
    pub fn handle_signal(&self, signal: Signal) -> Result<()> {
        match signal {
            Signal::Offer { sdp } => {
                // The robot is the offerer; an inbound Offer is unexpected but handled
                // for completeness (mirror of Peer::handle_signal).
                let desc = parse_sdp(&sdp, gst_webrtc::WebRTCSDPType::Offer)?;
                self.webrtcbin
                    .emit_by_name::<()>("set-remote-description", &[&desc, &None::<gst::Promise>]);
            }
            Signal::Answer { sdp } => {
                let desc = parse_sdp(&sdp, gst_webrtc::WebRTCSDPType::Answer)?;
                self.webrtcbin
                    .emit_by_name::<()>("set-remote-description", &[&desc, &None::<gst::Promise>]);
            }
            Signal::Ice {
                candidate,
                sdp_mline_index,
            } => {
                self.webrtcbin
                    .emit_by_name::<()>("add-ice-candidate", &[&sdp_mline_index, &candidate]);
            }
        }
        Ok(())
    }

    /// Sample this consumer's RTP stats (bytes sent, RTCP-reported RTT and loss).
    /// `f` runs later on a GStreamer thread, so the caller never waits.
    pub fn sample_rtp_stats(&self, f: impl FnOnce(crate::peer::RtpStats) + Send + 'static) {
        crate::peer::request_stats(&self.webrtcbin, move |s| {
            if let Some(s) = s {
                f(crate::peer::rtp_stats(s));
            }
        });
    }

    /// Latest GCC bandwidth estimate in bit/s; `None` without `rtpgccbwe`.
    pub fn estimated_bitrate(&self) -> Option<u32> {
        Some(self.gcc_bps.load(std::sync::atomic::Ordering::Relaxed)).filter(|&b| b > 0)
    }

    /// Answer a command on the reliable `command` channel.
    pub fn send_command_result(&self, result: &vantage_protocol::CommandResult) -> Result<()> {
        let bytes = vantage_protocol::codec::encode(result)?;
        self.command_channel
            .emit_by_name::<()>("send-data", &[&glib::Bytes::from(&bytes)]);
        Ok(())
    }

    /// Send bytes on the telemetry data channel.
    pub fn send_data(&self, bytes: &[u8]) -> Result<()> {
        if let Some(dc) = self.data_channel.lock().unwrap().as_ref() {
            let glib_bytes = glib::Bytes::from(bytes);
            dc.emit_by_name::<()>("send-data", &[&glib_bytes]);
        }
        Ok(())
    }
}

/// Build the raw pre-encode branch: queue → videoconvert → RGB appsink emitting
/// `RawFrame`s on `raw_tx`. Returns the three elements (appsink upcast to Element)
/// so the caller can add and link them. Lifted verbatim from 4a's `add_video_source`.
fn build_raw_branch(
    raw_tx: &mpsc::Sender<RawFrame>,
) -> Result<(gst::Element, gst::Element, gst::Element)> {
    let rqueue = gst::ElementFactory::make("queue").build()?;
    let rconvert = gst::ElementFactory::make("videoconvert").build()?;
    let rawsink = gst_app::AppSink::builder()
        .caps(
            &gst::Caps::builder("video/x-raw")
                .field("format", "RGB")
                .build(),
        )
        .max_buffers(2)
        .drop(true)
        .build();
    {
        let raw_tx = raw_tx.clone();
        let dropped = std::sync::atomic::AtomicU64::new(0);
        rawsink.set_callbacks(
            gst_app::AppSinkCallbacks::builder()
                .new_sample(move |sink| {
                    let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                    let stamp =
                        capture_time(sink, &sample).unwrap_or_else(std::time::SystemTime::now);
                    let buffer = sample.buffer().ok_or(gst::FlowError::Error)?;
                    let caps = sample.caps().ok_or(gst::FlowError::Error)?;
                    let info =
                        gst_video::VideoInfo::from_caps(caps).map_err(|_| gst::FlowError::Error)?;
                    let frame = gst_video::VideoFrameRef::from_buffer_ref_readable(buffer, &info)
                        .map_err(|_| gst::FlowError::Error)?;
                    let width = info.width() as usize;
                    let height = info.height() as usize;
                    let stride = frame.plane_stride()[0] as usize;
                    let src = frame.plane_data(0).map_err(|_| gst::FlowError::Error)?;
                    let mut data = Vec::with_capacity(width * height * 3);
                    for row in 0..height {
                        let start = row * stride;
                        data.extend_from_slice(&src[start..start + width * 3]);
                    }
                    crate::peer::try_push_frame(
                        &raw_tx,
                        RawFrame {
                            width: width as u32,
                            height: height as u32,
                            encoding: "rgb8".into(),
                            data,
                            stamp,
                        },
                        &dropped,
                    );
                    Ok(gst::FlowSuccess::Ok)
                })
                .build(),
        );
    }
    let rawsink_el: gst::Element = rawsink.upcast();
    Ok((rqueue, rconvert, rawsink_el))
}

/// Wall time minus how long ago (on the pipeline clock) the buffer's PTS was,
/// so the stamp excludes queueing and conversion downstream of the source.
fn capture_time(sink: &gst_app::AppSink, sample: &gst::Sample) -> Option<std::time::SystemTime> {
    let pts = sample.buffer()?.pts()?;
    let segment = sample.segment()?.downcast_ref::<gst::ClockTime>()?;
    let pts_running = segment.to_running_time(pts)?;
    let now_running = sink.clock()?.time().checked_sub(sink.base_time()?)?;
    let age = now_running.saturating_sub(pts_running);
    std::time::SystemTime::now().checked_sub(std::time::Duration::from_nanos(age.nseconds()))
}

/// Request a `src_%u` pad off the tee and link it to a downstream element's sink.
fn link_tee(tee: &gst::Element, downstream: &gst::Element) -> Result<()> {
    let tee_src = tee
        .request_pad_simple("src_%u")
        .context("tee has no src pad")?;
    let sink = downstream
        .static_pad("sink")
        .context("downstream has no sink pad")?;
    tee_src.link(&sink)?;
    Ok(())
}

/// `VANTAGE_VIDEO_SOURCE=camera` → v4l2src (`VANTAGE_CAMERA_DEVICE`, default /dev/video0);
/// `VANTAGE_VIDEO_SOURCE=libcamera` → libcamerasrc (Raspberry Pi CSI camera modules,
/// which the legacy V4L2 stack can't drive; `VANTAGE_LIBCAMERA_NAME` selects a camera
/// by name when more than one is attached, default picks the first detected camera);
/// `VANTAGE_VIDEO_SOURCE=ros` → appsrc the host feeds through `RobotMedia::frame_input`
/// (vantage-robot's ROS image subscriber);
/// anything else (default) → videotestsrc SMPTE pattern.
fn build_source(kind: &str) -> Result<gst::Element> {
    if kind == "camera" {
        let dev = std::env::var("VANTAGE_CAMERA_DEVICE").unwrap_or_else(|_| "/dev/video0".into());
        tracing::info!("video source: camera {dev}");
        gst::ElementFactory::make("v4l2src")
            .property("device", dev.as_str())
            .build()
            .context("v4l2src — camera source")
    } else if kind == "libcamera" {
        let name = std::env::var("VANTAGE_LIBCAMERA_NAME").ok();
        tracing::info!(
            "video source: libcamera {}",
            name.as_deref().unwrap_or("(default)")
        );
        let mut builder = gst::ElementFactory::make("libcamerasrc");
        if let Some(name) = &name {
            builder = builder.property("camera-name", name.as_str());
        }
        builder.build().context(
            "libcamerasrc — Raspberry Pi CSI camera source (install gstreamer1.0-libcamera)",
        )
    } else if kind == "ros" {
        tracing::info!("video source: frames pushed from ROS");
        // Two frames of slack, oldest dropped: a slow encoder adds no latency.
        Ok(gst_app::AppSrc::builder()
            .is_live(true)
            .format(gst::Format::Time)
            .do_timestamp(true)
            .max_buffers(2)
            .leaky_type(gst_app::AppLeakyType::Downstream)
            .build()
            .upcast())
    } else {
        tracing::info!("video source: test pattern");
        gst::ElementFactory::make("videotestsrc")
            .property_from_str("pattern", "smpte")
            .property("is-live", true)
            .build()
            .context("videotestsrc")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ice() -> Vec<IceServer> {
        vec![IceServer {
            urls: vec!["stun:stun.l.google.com:19302".into()],
            username: None,
            credential: None,
        }]
    }

    #[tokio::test]
    async fn robot_offer_contains_video_mline() {
        let media = RobotMedia::new(&ice()).expect("robot media builds");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _consumer = media
            .add_consumer(SessionId("test".into()), tx)
            .expect("consumer builds");
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("offer produced within 5s");
        match ev {
            Some((_, PeerEvent::LocalDescription(Signal::Offer { sdp }))) => {
                assert!(
                    sdp.contains("m=video"),
                    "offer must contain a video m-line:\n{sdp}"
                );
            }
            other => panic!("expected an Offer, got {other:?}"),
        }
    }

    #[test]
    fn frame_layout_checks_geometry() {
        let layout = |width, stride| FrameLayout {
            format: PixelFormat::Rgb,
            width,
            height: 2,
            stride,
        };
        assert_eq!(layout(4, 12).required_len().unwrap(), 24);
        assert_eq!(layout(4, 16).required_len().unwrap(), 32);
        assert!(
            layout(4, 11).required_len().is_err(),
            "stride shorter than a row"
        );
        assert!(layout(0, 0).required_len().is_err(), "empty frame");
    }

    /// Pushed frames reach the encoder at their own size, with a padded stride,
    /// and a frame shorter than its layout is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn external_source_encodes_pushed_frames() {
        let media = RobotMedia::with_source(&[], "ros", None).expect("robot media builds");
        let input = media.frame_input().expect("external source has an input");
        assert!(media.recv_raw_frame().await.is_none(), "no raw branch");

        let layout = FrameLayout {
            format: PixelFormat::Rgb,
            width: 848,
            height: 480,
            stride: 848 * 3 + 16,
        };
        assert!(
            input.push(layout, vec![0u8; 100]).is_err(),
            "short frame accepted"
        );
        let pusher = Pusher::start(input, layout);

        // Open the valve as a viewer would, without needing webrtcbin's libnice.
        media.set_viewers(|_| 1);
        let encoded = encoder_buffers(&media, std::time::Duration::from_millis(1000)).await;
        pusher.stop();
        assert!(encoded > 0, "pushed frames never reached the encoder");
        let caps = media
            .enc
            .static_pad("sink")
            .unwrap()
            .current_caps()
            .unwrap();
        let s = caps.structure(0).unwrap();
        assert_eq!(s.get::<i32>("width").unwrap(), 848);
        assert_eq!(s.get::<i32>("height").unwrap(), 480);
    }

    /// Pushes `layout`-sized frames at ~30 fps until stopped.
    struct Pusher {
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        thread: std::thread::JoinHandle<()>,
    }

    impl Pusher {
        fn start(input: FrameInput, layout: FrameLayout) -> Self {
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = stop.clone();
            let len = (layout.stride * layout.height) as usize;
            let thread = std::thread::spawn(move || {
                while !flag.load(std::sync::atomic::Ordering::Relaxed) {
                    input.push(layout, vec![128u8; len]).expect("push");
                    std::thread::sleep(std::time::Duration::from_millis(33));
                }
            });
            Self { stop, thread }
        }

        fn stop(self) {
            self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
            self.thread.join().unwrap();
        }
    }

    #[test]
    fn max_fps_must_be_a_positive_whole_number() {
        assert_eq!(parse_max_fps(" 10 ").unwrap(), 10);
        assert!(parse_max_fps("0").is_err());
        assert!(parse_max_fps("7.5").is_err());
    }

    /// A 30 fps source capped at 10 encodes about 10 frames a second, for both a
    /// device-style source and a pushed one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn max_fps_drops_frames_before_the_encoder() {
        let window = std::time::Duration::from_secs(2);
        let in_range = |n: usize| (14..=26).contains(&n);

        let media = RobotMedia::with_source(&[], "test", Some(10)).expect("robot media builds");
        media.set_viewers(|_| 1);
        let n = encoder_buffers(&media, window).await;
        assert!(
            in_range(n),
            "test source: {n} frames in 2 s at a 10 fps cap"
        );

        let media = RobotMedia::with_source(&[], "ros", Some(10)).expect("robot media builds");
        let layout = FrameLayout {
            format: PixelFormat::Rgb,
            width: 320,
            height: 240,
            stride: 320 * 3,
        };
        let pusher = Pusher::start(media.frame_input().unwrap(), layout);
        media.set_viewers(|_| 1);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let n = encoder_buffers(&media, window).await;
        pusher.stop();
        assert!(
            in_range(n),
            "pushed source: {n} frames in 2 s at a 10 fps cap"
        );
    }

    #[tokio::test]
    async fn raw_frames_carry_recent_capture_stamp() {
        let media = RobotMedia::new(&[]).expect("robot media builds");
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), media.recv_raw_frame())
            .await
            .expect("raw frame within 5s")
            .expect("raw branch open");
        let age = std::time::SystemTime::now()
            .duration_since(frame.stamp)
            .expect("stamp not in the future");
        assert!(age < std::time::Duration::from_secs(2), "{age:?}");
    }

    /// A consumer whose session never connects still gets encoded buffers pushed
    /// at its `webrtcbin`, which blocks them until the transport is up. Removing it
    /// must not wait on that blocked push (#49).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remove_consumer_that_never_connected_does_not_hang() {
        let media = std::sync::Arc::new(RobotMedia::new(&[]).expect("robot media builds"));
        let baseline = media.pipeline.children().len();
        for i in 0..3 {
            let (tx, _rx) = mpsc::unbounded_channel();
            let consumer = media
                .add_consumer(SessionId(format!("stalled-{i}")), tx)
                .expect("consumer builds");
            // Let the encoder fill the queue and block inside webrtcbin.
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            // A plain thread, so a hang fails the test instead of wedging the runtime.
            let m = media.clone();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                m.remove_consumer(consumer);
                let _ = done_tx.send(());
            });
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("remove_consumer returns within 5s");
            // The off-thread teardown must actually finish, not just be scheduled.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while media.pipeline.children().len() != baseline {
                assert!(
                    std::time::Instant::now() < deadline,
                    "consumer {i} branch still in the pipeline after 5s"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }

    /// Count buffers reaching the encoder over `window`.
    async fn encoder_buffers(media: &RobotMedia, window: std::time::Duration) -> usize {
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c = count.clone();
        let pad = media.enc.static_pad("sink").unwrap();
        let probe = pad
            .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                gst::PadProbeReturn::Ok
            })
            .unwrap();
        tokio::time::sleep(window).await;
        pad.remove_probe(probe);
        count.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn encoder_runs_only_while_watched() {
        let media = RobotMedia::new(&[]).expect("robot media builds");
        let window = std::time::Duration::from_millis(500);
        assert_eq!(
            encoder_buffers(&media, window).await,
            0,
            "idle robot encodes"
        );
        // The raw (ROS) branch is not gated.
        tokio::time::timeout(std::time::Duration::from_secs(5), media.recv_raw_frame())
            .await
            .expect("raw frame while unwatched")
            .expect("raw branch open");

        let (tx, _rx) = mpsc::unbounded_channel();
        let c = media
            .add_consumer(SessionId("viewer".into()), tx)
            .expect("consumer builds");
        assert!(
            encoder_buffers(&media, window).await > 0,
            "watched robot not encoding"
        );

        media.remove_consumer(c);
        // Let a buffer already past the valve finish its push.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            encoder_buffers(&media, window).await,
            0,
            "encodes after last viewer left"
        );
    }

    #[test]
    fn lowest_estimate_ignores_consumers_without_one() {
        assert_eq!(lowest_estimate([].into_iter()), None);
        assert_eq!(lowest_estimate([0, 0].into_iter()), None);
        assert_eq!(
            lowest_estimate([2_500_000, 0, 600_000].into_iter()),
            Some(600_000)
        );
    }

    #[tokio::test]
    async fn add_consumer_twice_same_session_then_remove_is_clean() {
        let media = RobotMedia::new(&ice()).expect("robot media builds");
        let (tx, _rx) = mpsc::unbounded_channel();
        let session = SessionId("s".into());

        let c1 = media
            .add_consumer(session.clone(), tx.clone())
            .expect("first consumer builds");
        media.remove_consumer(c1);

        let c2 = media
            .add_consumer(session, tx)
            .expect("second consumer builds");
        media.remove_consumer(c2);
    }

    /// Poll `done` until it holds; panics after `limit`.
    fn wait_until(limit: std::time::Duration, what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + limit;
        while !done() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    fn gathering(bin: &gst::Element) -> gst_webrtc::WebRTCICEGatheringState {
        bin.property("ice-gathering-state")
    }

    /// Closing right after the offer, mid-gathering, must let gathering finish first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closing_early_waits_for_ice_gathering() {
        let media = RobotMedia::new(&[]).expect("robot media builds");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let consumer = media
            .add_consumer(SessionId("early".into()), tx)
            .expect("consumer builds");
        let bin = consumer.webrtcbin.clone();
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await;
        assert!(matches!(
            first,
            Ok(Some((_, PeerEvent::LocalDescription(_))))
        ));
        media.remove_consumer(consumer);
        wait_until(std::time::Duration::from_secs(8), "session closed", || {
            bin.current_state() == gst::State::Null
        });
        assert_eq!(
            gathering(&bin),
            gst_webrtc::WebRTCICEGatheringState::Complete
        );
        media.shutdown();
    }

    /// Two sessions that never finish gathering cost one 5 s limit between them, and
    /// do not keep a session that has finished open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_shares_one_gathering_limit() {
        let media = std::sync::Arc::new(RobotMedia::new(&[]).expect("robot media builds"));
        let (tx, _rx) = mpsc::unbounded_channel();
        let consumer = media
            .add_consumer(SessionId("ready".into()), tx)
            .expect("consumer builds");
        let ready = consumer.webrtcbin.clone();
        wait_until(std::time::Duration::from_secs(5), "gathered", || {
            gathering(&ready) == gst_webrtc::WebRTCICEGatheringState::Complete
        });
        // Never negotiated, so these never gather.
        let stuck: Vec<_> = (0..2)
            .map(|_| gst::ElementFactory::make("webrtcbin").build().unwrap())
            .collect();
        media.pipeline.add_many(&stuck).unwrap();
        for bin in &stuck {
            bin.sync_state_with_parent().unwrap();
        }

        let started = std::time::Instant::now();
        let m = media.clone();
        let shutdown = std::thread::spawn(move || m.shutdown());
        wait_until(
            std::time::Duration::from_secs(3),
            "ready one closed",
            || ready.current_state() == gst::State::Null,
        );
        assert!(stuck.iter().all(|b| b.current_state() != gst::State::Null));
        shutdown.join().unwrap();
        let took = started.elapsed().as_secs_f32();
        assert!((5.0..8.0).contains(&took), "shutdown took {took} s");
        assert!(stuck.iter().all(|b| b.current_state() == gst::State::Null));
    }
}
