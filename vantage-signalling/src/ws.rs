use std::time::{Duration, Instant};

use anyhow::Result;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{StatusCode, header::AUTHORIZATION};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, accept_async, accept_hdr_async, connect_async,
    tungstenite::Message,
};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
type ServerWsStream = WebSocketStream<TcpStream>;

pub struct CoordinatorWs {
    inner: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

pub struct CoordinatorWsTx {
    sink: SplitSink<WsStream, Message>,
}
pub struct CoordinatorWsRx {
    stream: SplitStream<WsStream>,
    last_frame: Instant,
}

impl CoordinatorWs {
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_with_token(url, None).await
    }

    /// Connect presenting `Authorization: Bearer <token>` when a token is given
    /// (the coordinator's VANTAGE_COORDINATOR_TOKEN, or the robot's
    /// VANTAGE_DIRECT_SECRET on the LAN path). None connects plain.
    pub async fn connect_with_token(url: &str, token: Option<&str>) -> Result<Self> {
        let (inner, _resp) = connect_async(auth_request(url, token)?).await?;
        Ok(Self { inner })
    }

    pub async fn send<T: serde::Serialize>(&mut self, msg: &T) -> Result<()> {
        let txt = serde_json::to_string(msg)?;
        self.inner.send(Message::Text(txt.into())).await?;
        Ok(())
    }

    pub async fn recv<T: serde::de::DeserializeOwned>(&mut self) -> Result<Option<T>> {
        while let Some(item) = self.inner.next().await {
            if let Message::Text(t) = item? {
                return Ok(Some(serde_json::from_str(&t)?));
            }
        }
        Ok(None)
    }

    /// Split into independent send/receive halves for use in a select loop.
    pub fn split(self) -> (CoordinatorWsTx, CoordinatorWsRx) {
        let (sink, stream) = self.inner.split();
        let last_frame = Instant::now();
        (
            CoordinatorWsTx { sink },
            CoordinatorWsRx { stream, last_frame },
        )
    }
}

fn auth_request(
    url: &str,
    token: Option<&str>,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = url.into_client_request()?;
    if let Some(t) = token {
        let value = format!("Bearer {t}")
            .parse()
            .map_err(|e| anyhow::anyhow!("token is not header-safe: {e}"))?;
        req.headers_mut().insert(
            tokio_tungstenite::tungstenite::http::header::AUTHORIZATION,
            value,
        );
    }
    Ok(req)
}

impl CoordinatorWsTx {
    pub async fn send<T: serde::Serialize>(&mut self, msg: &T) -> Result<()> {
        let txt = serde_json::to_string(msg)?;
        self.sink.send(Message::Text(txt.into())).await?;
        Ok(())
    }

    /// WS-level keepalive: after negotiation the media flows peer-to-peer and no
    /// signalling is sent, so this is the only traffic keeping the coordinator's
    /// idle reaper (20s) from dropping a healthy client.
    pub async fn send_ping(&mut self) -> Result<()> {
        self.sink.send(Message::Ping(vec![].into())).await?;
        Ok(())
    }
}

impl CoordinatorWsRx {
    /// Time since `recv` last saw a frame of any kind, pongs included.
    pub fn silence(&self) -> Duration {
        self.last_frame.elapsed()
    }

    pub async fn recv<T: serde::de::DeserializeOwned>(&mut self) -> Result<Option<T>> {
        while let Some(item) = self.stream.next().await {
            self.last_frame = Instant::now();
            if let Message::Text(t) = item? {
                return Ok(Some(serde_json::from_str(&t)?));
            }
        }
        Ok(None)
    }
}

/// Server side of a signalling WebSocket: the robot's direct LAN listener accepts a
/// client here and speaks the same ServerMsg/ClientMsg the coordinator relays.
pub struct PeerWs {
    inner: ServerWsStream,
}

pub struct PeerWsTx {
    sink: SplitSink<ServerWsStream, Message>,
}
pub struct PeerWsRx {
    stream: SplitStream<ServerWsStream>,
}

/// The caller's `Authorization: Bearer` secret was missing or wrong. The upgrade
/// was refused with 401, so no WebSocket exists.
#[derive(Debug, thiserror::Error)]
#[error("missing or wrong secret")]
pub struct Unauthorized;

impl PeerWs {
    /// Complete the WebSocket handshake on an accepted TCP connection.
    pub async fn accept(stream: TcpStream) -> Result<Self> {
        let inner = accept_async(stream).await?;
        Ok(Self { inner })
    }

    /// Like `accept`, but refuse the upgrade with 401 unless the request carries
    /// `Authorization: Bearer <secret>`. Fails with `Unauthorized` on a refusal.
    pub async fn accept_with_secret(stream: TcpStream, secret: &str) -> Result<Self> {
        // tungstenite's Callback trait fixes this signature.
        #[allow(clippy::result_large_err)]
        let check = |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
            let presented = req
                .headers()
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            match presented {
                Some(p)
                    if vantage_protocol::auth::constant_time_eq(
                        p.as_bytes(),
                        secret.as_bytes(),
                    ) =>
                {
                    Ok(resp)
                }
                _ => {
                    let mut reject = ErrorResponse::new(None);
                    *reject.status_mut() = StatusCode::UNAUTHORIZED;
                    Err(reject)
                }
            }
        };
        match accept_hdr_async(stream, check).await {
            Ok(inner) => Ok(Self { inner }),
            Err(tokio_tungstenite::tungstenite::Error::Http(r))
                if r.status() == StatusCode::UNAUTHORIZED =>
            {
                Err(Unauthorized.into())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn split(self) -> (PeerWsTx, PeerWsRx) {
        let (sink, stream) = self.inner.split();
        (PeerWsTx { sink }, PeerWsRx { stream })
    }
}

impl PeerWsTx {
    pub async fn send<T: serde::Serialize>(&mut self, msg: &T) -> Result<()> {
        let txt = serde_json::to_string(msg)?;
        self.sink.send(Message::Text(txt.into())).await?;
        Ok(())
    }
}

impl PeerWsRx {
    pub async fn recv<T: serde::de::DeserializeOwned>(&mut self) -> Result<Option<T>> {
        while let Some(item) = self.stream.next().await {
            if let Message::Text(t) = item? {
                return Ok(Some(serde_json::from_str(&t)?));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_request_carries_bearer_header() {
        let req = auth_request("ws://localhost:8080/ws/robot", Some("tok")).unwrap();
        assert_eq!(req.headers().get("authorization").unwrap(), "Bearer tok");
    }

    #[test]
    fn auth_request_without_token_has_no_header() {
        let req = auth_request("ws://localhost:8080/ws/robot", None).unwrap();
        assert!(req.headers().get("authorization").is_none());
    }

    /// Dial a one-shot `accept_with_secret` listener presenting `presented`.
    async fn dial(secret: &str, presented: Option<&str>) -> (Result<()>, Result<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let secret = secret.to_string();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            PeerWs::accept_with_secret(stream, &secret).await.map(drop)
        });
        let client = CoordinatorWs::connect_with_token(&url, presented)
            .await
            .map(drop);
        (server.await.unwrap(), client)
    }

    #[tokio::test]
    async fn accept_with_secret_admits_the_right_secret() {
        let (server, client) = dial("s3cret", Some("s3cret")).await;
        server.expect("server accepts");
        client.expect("client connects");
    }

    #[tokio::test]
    async fn accept_with_secret_refuses_wrong_or_missing_secret() {
        for presented in [Some("wrong"), Some("s3cre"), Some(""), None] {
            let (server, client) = dial("s3cret", presented).await;
            let err = server.expect_err("server must refuse");
            assert!(err.is::<Unauthorized>(), "{presented:?}: {err:#}");
            let err = client.expect_err("client must not get a socket");
            assert!(err.to_string().contains("401"), "{presented:?}: {err:#}");
        }
    }
}
