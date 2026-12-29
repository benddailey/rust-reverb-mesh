//! One peer connection, whichever side opened it: wraps axum's server-side WebSocket and tokio-tungstenite's
//! client-side one behind the same text/ping/close interface.

use super::wire::{self, Envelope};
use axum::extract::ws::{Message as AxumMessage, WebSocket};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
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
        let sink = sink.sink_map_err(io::Error::other).with(|out: Outgoing| async move {
            Ok::<_, io::Error>(match out {
                Outgoing::Text(text) => AxumMessage::Text(text.as_ref().into()),
                Outgoing::Ping => AxumMessage::Ping(Default::default()),
                Outgoing::Close => AxumMessage::Close(None),
            })
        });
        let stream = stream.map(|message| match message.map_err(io::Error::other)? {
            AxumMessage::Text(text) => Ok(Incoming::Text(text.as_str().to_owned())),
            AxumMessage::Ping(_) => Ok(Incoming::Ping),
            AxumMessage::Pong(_) => Ok(Incoming::Pong),
            AxumMessage::Close(_) => Ok(Incoming::Close),
            AxumMessage::Binary(_) => Err(binary()),
        });
        PeerSocket {
            sink: Box::pin(sink),
            stream: Box::pin(stream),
        }
    }

    pub(crate) fn from_tungstenite<S>(socket: WebSocketStream<S>) -> PeerSocket
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (sink, stream) = socket.split();
        let sink = sink.sink_map_err(io::Error::other).with(|out: Outgoing| async move {
            Ok::<_, io::Error>(match out {
                Outgoing::Text(text) => TungsteniteMessage::text(text.as_ref()),
                Outgoing::Ping => TungsteniteMessage::Ping(Default::default()),
                Outgoing::Close => TungsteniteMessage::Close(None),
            })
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
            sink: Box::pin(sink),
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
