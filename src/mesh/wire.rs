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
        /// Whether the answer carries each channel's cached event.
        cache: bool,
    },
    /// A kind of question from a later protocol version. It is answered with [`Reply::Unknown`], so the asker
    /// doesn't wait for its timeout.
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Reply {
    Connections {
        count: usize,
    },
    Facts {
        channels: BTreeMap<String, Facts>,
    },
    /// The empty answer to a question of an unknown kind, or a kind of reply from a later protocol version; it adds
    /// nothing to any answer.
    #[serde(other)]
    Unknown,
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
    /// The arbiter settled the link, its `link`-th to this node or later: a link settled later has a higher one.
    Settled {
        link: u64,
    },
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
    /// One part of the answer to the question `id`; a large `Facts` reply comes in several, the final one `last`.
    Answer {
        id: u64,
        reply: Reply,
        last: bool,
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

/// Splits the answer to the question `id` into envelopes of about `max_bytes` each, as [`snapshot_chunks`] does a
/// snapshot: always at least one, the final one `last`, each part with at least one channel, so a single channel larger
/// than `max_bytes` still goes out whole.
pub(crate) fn answer_chunks(id: u64, reply: Reply, max_bytes: usize) -> Vec<Envelope> {
    let answer = |reply, last| Envelope::Answer { id, reply, last };
    let channels = match reply {
        Reply::Facts { channels } => channels,
        reply @ (Reply::Connections { .. } | Reply::Unknown) => return vec![answer(reply, true)],
    };
    let base = encode(&answer(
        Reply::Facts {
            channels: BTreeMap::new(),
        },
        false,
    ))
    .len();
    let mut parts: Vec<BTreeMap<String, Facts>> = Vec::new();
    let mut current = BTreeMap::new();
    let mut size = base;
    for (name, facts) in channels {
        // "name":{…} plus a separating comma.
        let entry = serde_json::to_string(&name).expect("a name always serializes").len()
            + serde_json::to_string(&facts).expect("facts always serialize").len()
            + 2;
        if !current.is_empty() && size + entry > max_bytes {
            parts.push(std::mem::take(&mut current));
            size = base;
        }
        current.insert(name, facts);
        size += entry;
    }
    if !current.is_empty() || parts.is_empty() {
        parts.push(current);
    }
    let count = parts.len();
    parts
        .into_iter()
        .enumerate()
        .map(|(i, channels)| answer(Reply::Facts { channels }, i + 1 == count))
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
        assert_eq!(
            decode(r#"{"type":"settled","link":2,"extra":[1]}"#).unwrap(),
            Envelope::Settled { link: 2 }
        );
        assert!(
            decode(r#"{"type":"settled"}"#).is_err(),
            "every v1 peer sends the link's order"
        );
        let proven = decode(r#"{"type":"proven","proof":"p","extra":1}"#).unwrap();
        assert_eq!(proven, Envelope::Proven { proof: "p".into() });
    }

    #[test]
    fn unknown_question_and_reply_kinds_decode() {
        assert_eq!(
            decode(r#"{"type":"ask","id":4,"question":{"kind":"from_the_future","x":1}}"#).unwrap(),
            Envelope::Ask {
                id: 4,
                question: Question::Unknown
            }
        );
        assert_eq!(
            decode(r#"{"type":"answer","id":4,"reply":{"kind":"from_the_future","x":1},"last":true}"#).unwrap(),
            Envelope::Answer {
                id: 4,
                reply: Reply::Unknown,
                last: true
            }
        );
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
            Envelope::Settled { link: 3 },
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
                    cache: true,
                },
            },
            Envelope::Ask {
                id: 3,
                question: Question::Facts {
                    app: "a".into(),
                    prefix: None,
                    channels: None,
                    cache: false,
                },
            },
            Envelope::Answer {
                id: 1,
                reply: Reply::Connections { count: 3 },
                last: true,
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
                last: false,
            },
            Envelope::Ask {
                id: 4,
                question: Question::Unknown,
            },
            Envelope::Answer {
                id: 4,
                reply: Reply::Unknown,
                last: true,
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

    #[test]
    fn large_answers_split_and_end_with_last() {
        let facts = |n: usize| Facts {
            subscribers: n,
            cache: Some(Cached {
                frame: "x".repeat(300),
                at: n as u64,
            }),
        };
        let channels: BTreeMap<String, Facts> = (0..50).map(|n| (format!("cache-{n:02}"), facts(n))).collect();
        let one = serde_json::to_string(&facts(0)).unwrap().len() + 16;
        let parts = answer_chunks(
            7,
            Reply::Facts {
                channels: channels.clone(),
            },
            2048,
        );
        assert!(parts.len() > 5);

        let mut restored = BTreeMap::new();
        for (i, part) in parts.iter().enumerate() {
            assert!(
                encode(part).len() <= 2048 + one,
                "part {i} is {} bytes",
                encode(part).len()
            );
            let Envelope::Answer {
                id: 7,
                reply: Reply::Facts { channels },
                last,
            } = part
            else {
                panic!("not a facts answer: {part:?}")
            };
            assert_eq!(*last, i == parts.len() - 1);
            assert!(!channels.is_empty());
            restored.extend(channels.clone());
        }
        assert_eq!(restored, channels);

        let empty = Reply::Facts {
            channels: BTreeMap::new(),
        };
        assert_eq!(
            answer_chunks(7, empty.clone(), 2048),
            vec![Envelope::Answer {
                id: 7,
                reply: empty,
                last: true
            }]
        );
        let count = Reply::Connections { count: 3 };
        assert_eq!(
            answer_chunks(7, count.clone(), 1),
            vec![Envelope::Answer {
                id: 7,
                reply: count,
                last: true
            }]
        );
    }
}
