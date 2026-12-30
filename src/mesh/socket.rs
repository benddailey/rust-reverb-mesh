//! One peer connection, whichever side opened it: wraps axum's server-side WebSocket and tokio-tungstenite's
//! client-side one behind the same text/ping/close interface.

use super::wire::{self, Envelope};
use axum::extract::ws::{Message as AxumMessage, WebSocket};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as TungsteniteMessage;

/// What a peer sent. Binary frames are an error, not an item.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Incoming {
    Text(String),
    Ping,
    Pong,
    Close,
}

#[derive(Debug)]
pub(crate) enum Outgoing {
    Text(Arc<str>),
    Ping,
    Close,
}

pub(crate) type PeerSink = Pin<Box<dyn Sink<Outgoing, Error = io::Error> + Send>>;
pub(crate) type PeerStream = Pin<Box<dyn Stream<Item = io::Result<Incoming>> + Send>>;

pub(crate) struct PeerSocket {
    sink: PeerSink,
    stream: PeerStream,
}

fn binary() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "peers speak text frames only")
}

impl PeerSocket {
    pub(crate) fn from_axum(socket: WebSocket) -> PeerSocket {
        let (sink, stream) = socket.split();
        let sink = adapt(sink, |out| match out {
            Outgoing::Text(text) => AxumMessage::Text(text.as_ref().into()),
            Outgoing::Ping => AxumMessage::Ping(Default::default()),
            Outgoing::Close => AxumMessage::Close(None),
        });
        let stream = stream.map(|message| match message.map_err(io::Error::other)? {
            AxumMessage::Text(text) => Ok(Incoming::Text(text.as_str().to_owned())),
            AxumMessage::Ping(_) => Ok(Incoming::Ping),
            AxumMessage::Pong(_) => Ok(Incoming::Pong),
            AxumMessage::Close(_) => Ok(Incoming::Close),
            AxumMessage::Binary(_) => Err(binary()),
        });
        PeerSocket {
            sink,
            stream: Box::pin(stream),
        }
    }

    pub(crate) fn from_tungstenite<S>(socket: WebSocketStream<S>) -> PeerSocket
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (sink, stream) = socket.split();
        let sink = adapt(sink, |out| match out {
            Outgoing::Text(text) => TungsteniteMessage::text(text.as_ref()),
            Outgoing::Ping => TungsteniteMessage::Ping(Default::default()),
            Outgoing::Close => TungsteniteMessage::Close(None),
        });
        let stream = stream.filter_map(|message| async move {
            Some(match message.map_err(io::Error::other) {
                Ok(TungsteniteMessage::Text(text)) => Ok(Incoming::Text(text.as_str().to_owned())),
                Ok(TungsteniteMessage::Ping(_)) => Ok(Incoming::Ping),
                Ok(TungsteniteMessage::Pong(_)) => Ok(Incoming::Pong),
                Ok(TungsteniteMessage::Close(_)) => Ok(Incoming::Close),
                Ok(TungsteniteMessage::Binary(_)) => Err(binary()),
                // Raw frames are never produced when reading.
                Ok(TungsteniteMessage::Frame(_)) => return None,
                Err(error) => Err(error),
            })
        });
        PeerSocket {
            sink,
            stream: Box::pin(stream),
        }
    }

    pub(crate) async fn send(&mut self, envelope: &Envelope) -> io::Result<()> {
        self.sink.send(Outgoing::Text(wire::encode(envelope))).await
    }

    /// The next envelope, skipping pings and pongs; `None` once the peer closes. A frame that isn't a text
    /// envelope is `InvalidData`.
    pub(crate) async fn recv_envelope(&mut self) -> io::Result<Option<Envelope>> {
        loop {
            match self.stream.next().await {
                None | Some(Ok(Incoming::Close)) => return Ok(None),
                Some(Ok(Incoming::Ping | Incoming::Pong)) => {}
                Some(Ok(Incoming::Text(text))) => {
                    return wire::decode(&text)
                        .map(Some)
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error));
                }
                Some(Err(error)) => return Err(error),
            }
        }
    }

    pub(crate) fn split(self) -> (PeerSink, PeerStream) {
        (self.sink, self.stream)
    }
}

/// A WebSocket's sink as a [`PeerSink`], converting each message with `convert`.
fn adapt<S, M, E>(sink: S, convert: fn(Outgoing) -> M) -> PeerSink
where
    S: Sink<M, Error = E> + Send + Unpin + 'static,
    M: Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    Box::pin(Adapted { sink, convert })
}

/// A sink of [`Outgoing`] messages over a WebSocket's own sink. Each error is converted as it comes, so a sink that
/// fails keeps failing, where `sink_map_err` panics on its second error.
struct Adapted<S, M> {
    sink: S,
    convert: fn(Outgoing) -> M,
}

impl<S, M, E> Sink<Outgoing> for Adapted<S, M>
where
    S: Sink<M, Error = E> + Unpin,
    E: std::error::Error + Send + Sync + 'static,
{
    type Error = io::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.sink).poll_ready(cx).map_err(io::Error::other)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Outgoing) -> io::Result<()> {
        let message = (self.convert)(item);
        Pin::new(&mut self.sink).start_send(message).map_err(io::Error::other)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.sink).poll_flush(cx).map_err(io::Error::other)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.sink).poll_close(cx).map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sink whose every operation fails, as a socket's does once its connection is gone.
    struct Broken;

    impl Sink<String> for Broken {
        type Error = io::Error;

        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
        }

        fn start_send(self: Pin<&mut Self>, _: String) -> io::Result<()> {
            Err(io::ErrorKind::BrokenPipe.into())
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
        }

        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
        }
    }

    #[tokio::test]
    async fn a_sink_reports_every_failure_rather_than_panicking_after_the_first() {
        let mut sink = adapt(Broken, |_| String::new());

        assert!(sink.send(Outgoing::Ping).await.is_err());
        assert!(sink.send(Outgoing::Close).await.is_err());
        assert!(sink.close().await.is_err());
    }
}
