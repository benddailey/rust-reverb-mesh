//! The JSON messages peers exchange.

use super::NodeId;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The protocol versions this build speaks, as (min, max).
pub(crate) const PROTOCOL: (u32, u32) = (1, 1);

/// The highest version both sides speak, if any.
pub(crate) fn negotiate(ours: (u32, u32), theirs: (u32, u32)) -> Option<u32> {
    let version = ours.1.min(theirs.1);
    (version >= ours.0 && version >= theirs.0).then_some(version)
}

/// One user on a presence channel, as the node holding their subscription knows it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Member {
    /// The subscription's `channel_data` object.
    pub data: Map<String, Value>,
    /// Milliseconds since the UNIX epoch when the user first joined on that node.
    pub at: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ChannelMembers {
    pub channel: String,
    pub members: Vec<Member>,
}

/// A channel's cached last event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Cached {
    pub frame: String,
    pub at: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Facts {
    pub subscribers: usize,
    pub cache: Option<Cached>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Question {
    Connections {
        app: String,
    },
    Facts {
        app: String,
        prefix: Option<String>,
        channels: Option<Vec<String>>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Reply {
    Connections { count: usize },
    Facts { channels: BTreeMap<String, Facts> },
}

/// A message on a peer link. Unknown types decode as `Unknown`; unknown fields are ignored.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Envelope {
    Hello {
        min: u32,
        max: u32,
        node: NodeId,
        nonce: String,
        apps: String,
        keys: Vec<String>,
    },
    Challenge {
        version: u32,
        node: NodeId,
        nonce: String,
        apps: String,
        keys: Vec<String>,
    },
    Prove {
        key: String,
        proof: String,
    },
    Proven {
        proof: String,
    },
    Settled,
    Refuse {
        reason: String,
    },
    Deliver {
        app: String,
        channel: String,
        frame: String,
        except: Option<String>,
        cache: bool,
        at: u64,
    },
    Joined {
        app: String,
        channel: String,
        member: Member,
    },
    Left {
        app: String,
        channel: String,
        user_id: Value,
    },
    Snapshot {
        app: String,
        channels: Vec<ChannelMembers>,
        last: bool,
    },
    Terminate {
        app: String,
        user: String,
    },
    Ask {
        id: u64,
        question: Question,
    },
    Answer {
        id: u64,
        reply: Reply,
    },
    Bye,
    #[serde(other)]
    Unknown,
}

pub(crate) fn encode(envelope: &Envelope) -> Arc<str> {
    serde_json::to_string(envelope)
        .expect("an envelope always serializes")
        .into()
}

pub(crate) fn decode(text: &str) -> Result<Envelope, serde_json::Error> {
    serde_json::from_str(text)
}

/// Splits an app's presence members into snapshot envelopes of about `max_bytes` each. Always yields at least one
/// envelope and marks the final one `last`. A chunk carries at least one member, so a single member larger than
/// `max_bytes` still goes out whole; a channel too large for one chunk continues in the next under the same name.
// Task 11 sends presence snapshots in chunks.
#[allow(dead_code)]
pub(crate) fn snapshot_chunks(app: &str, channels: Vec<ChannelMembers>, max_bytes: usize) -> Vec<Envelope> {
    let snapshot = |channels, last| Envelope::Snapshot {
        app: app.to_owned(),
        channels,
        last,
    };
    let base = encode(&snapshot(vec![], false)).len();
    let mut chunks: Vec<Vec<ChannelMembers>> = Vec::new();
    let mut current: Vec<ChannelMembers> = Vec::new();
    let mut size = base;
    for ChannelMembers { channel, members } in channels {
        // The channel's own framing: {"channel":"…","members":[]} plus a separating comma.
        let framing = encode(&snapshot(
            vec![ChannelMembers {
                channel: channel.clone(),
                members: vec![],
            }],
            false,
        ))
        .len()
            - base
            + 1;
        for member in members {
            let member_size = serde_json::to_string(&member)
                .expect("a member always serializes")
                .len()
                + 1;
            let opens = current.last().is_none_or(|open| open.channel != channel);
            let needed = member_size + if opens { framing } else { 0 };
            if !current.is_empty() && size + needed > max_bytes {
                chunks.push(std::mem::take(&mut current));
                size = base;
            }
            if current.last().is_none_or(|open| open.channel != channel) {
                current.push(ChannelMembers {
                    channel: channel.clone(),
                    members: vec![],
                });
                size += framing;
            }
            current
                .last_mut()
                .expect("a channel was just opened")
                .members
                .push(member);
            size += member_size;
        }
    }
    if !current.is_empty() || chunks.is_empty() {
        chunks.push(current);
    }
    let count = chunks.len();
    chunks
        .into_iter()
        .enumerate()
        .map(|(i, channels)| snapshot(channels, i + 1 == count))
        .collect()
}

/// The largest message a peer link accepts: generous enough for any frame an app may publish.
pub(crate) fn max_message_size(settings: &crate::config::reverb::Reverb) -> usize {
    let largest_app = settings.apps.iter().map(|app| app.max_message_size).max().unwrap_or(0);
    4 * settings.max_request_size.max(largest_app) + 64 * 1024
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiates_the_highest_shared_version() {
        assert_eq!(negotiate((1, 1), (1, 2)), Some(1));
        assert_eq!(negotiate((2, 2), (1, 1)), None);
        assert_eq!(negotiate((1, 2), (1, 2)), Some(2));
    }

    #[test]
    fn unknown_types_and_fields_decode() {
        assert_eq!(
            decode(r#"{"type":"from_the_future","x":1}"#).unwrap(),
            Envelope::Unknown
        );
        assert_eq!(decode(r#"{"type":"bye","extra":true}"#).unwrap(), Envelope::Bye);
        assert_eq!(decode(r#"{"type":"settled","extra":[1]}"#).unwrap(), Envelope::Settled);
        let proven = decode(r#"{"type":"proven","proof":"p","extra":1}"#).unwrap();
        assert_eq!(proven, Envelope::Proven { proof: "p".into() });
    }

    fn member(n: usize, info: usize) -> Member {
        let mut data = Map::new();
        data.insert("user_id".into(), Value::from(n));
        data.insert("user_info".into(), Value::from("x".repeat(info)));
        Member {
            data,
            at: 1_700_000_000_000 + n as u64,
        }
    }

    #[test]
    fn envelopes_round_trip() {
        let node = NodeId::random();
        assert_eq!(node.to_string().len(), 32);
        let envelopes = vec![
            Envelope::Hello {
                min: 1,
                max: 2,
                node: node.clone(),
                nonce: "n".into(),
                apps: "a".into(),
                keys: vec!["k".into()],
            },
            Envelope::Challenge {
                version: 1,
                node: node.clone(),
                nonce: "n".into(),
                apps: "a".into(),
                keys: vec![],
            },
            Envelope::Prove {
                key: "k".into(),
                proof: "p".into(),
            },
            Envelope::Proven { proof: "p".into() },
            Envelope::Settled,
            Envelope::Refuse { reason: "no".into() },
            Envelope::Deliver {
                app: "a".into(),
                channel: "c".into(),
                frame: "{}".into(),
                except: Some("1.2".into()),
                cache: true,
                at: 7,
            },
            Envelope::Deliver {
                app: "a".into(),
                channel: "c".into(),
                frame: "{}".into(),
                except: None,
                cache: false,
                at: 7,
            },
            Envelope::Joined {
                app: "a".into(),
                channel: "presence-c".into(),
                member: member(1, 3),
            },
            Envelope::Left {
                app: "a".into(),
                channel: "presence-c".into(),
                user_id: Value::from("1"),
            },
            Envelope::Snapshot {
                app: "a".into(),
                channels: vec![ChannelMembers {
                    channel: "presence-c".into(),
                    members: vec![member(1, 3)],
                }],
                last: true,
            },
            Envelope::Terminate {
                app: "a".into(),
                user: "1".into(),
            },
            Envelope::Ask {
                id: 1,
                question: Question::Connections { app: "a".into() },
            },
            Envelope::Ask {
                id: 2,
                question: Question::Facts {
                    app: "a".into(),
                    prefix: Some("p".into()),
                    channels: Some(vec!["c".into()]),
                },
            },
            Envelope::Answer {
                id: 1,
                reply: Reply::Connections { count: 3 },
            },
            Envelope::Answer {
                id: 2,
                reply: Reply::Facts {
                    channels: BTreeMap::from([
                        (
                            "c".to_owned(),
                            Facts {
                                subscribers: 2,
                                cache: Some(Cached {
                                    frame: "{}".into(),
                                    at: 9,
                                }),
                            },
                        ),
                        ("d".to_owned(), Facts::default()),
                    ]),
                },
            },
            Envelope::Bye,
        ];
        for envelope in envelopes {
            assert_eq!(decode(&encode(&envelope)).unwrap(), envelope, "{envelope:?}");
        }
    }

    #[test]
    fn large_snapshots_split_and_end_with_last() {
        let input: Vec<ChannelMembers> = (0..3)
            .map(|c| ChannelMembers {
                channel: format!("presence-{c}"),
                members: (0..200).map(|n| member(n, 100)).collect(),
            })
            .collect();
        let one = serde_json::to_string(&member(0, 100)).unwrap().len();
        let chunks = snapshot_chunks("app", input.clone(), 1024);
        assert!(chunks.len() > 3);

        let mut restored: Vec<ChannelMembers> = Vec::new();
        for (i, chunk) in chunks.iter().enumerate() {
            assert!(
                encode(chunk).len() <= 1024 + one,
                "chunk {i} is {} bytes",
                encode(chunk).len()
            );
            let Envelope::Snapshot { app, channels, last } = chunk else {
                panic!("not a snapshot")
            };
            assert_eq!(app, "app");
            assert_eq!(*last, i == chunks.len() - 1);
            assert!(!channels.is_empty() && channels.iter().all(|c| !c.members.is_empty()));
            for part in channels {
                match restored.last_mut() {
                    Some(prev) if prev.channel == part.channel => prev.members.extend(part.members.clone()),
                    _ => restored.push(part.clone()),
                }
            }
        }
        assert_eq!(restored, input);

        let empty = snapshot_chunks("app", vec![], 1024);
        assert_eq!(
            empty,
            vec![Envelope::Snapshot {
                app: "app".into(),
                channels: vec![],
                last: true
            }]
        );
    }
}
