//! Pure DHT message codecs only; no routing, token service or networking.

pub mod krpc;
pub mod mutable;
mod security;

/// A DHT node identity, distinct from a torrent's v1 info hash. All bit patterns
/// are structurally valid; this is not proof of node ownership or reachability.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct NodeId(pub [u8; 20]);

use std::net::SocketAddr;

/// A DHT contact; IPv4 and IPv6 contacts belong to separate routing tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Contact {
    pub id: NodeId,
    pub address: SocketAddr,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedPutMutable {
    pub key: [u8; mutable::PUBLIC_KEY_LEN],
    pub sig: [u8; mutable::SIGNATURE_LEN],
    pub seq: i64,
    pub salt: Vec<u8>,
    pub cas: Option<i64>,
}
#[derive(Clone, Debug)]
pub enum OwnedQuery {
    Ping,
    FindNode(NodeId),
    GetPeers([u8; 20]),
    AnnouncePeer {
        hash: [u8; 20],
        port: u16,
        token: Vec<u8>,
    },
    Get {
        target: NodeId,
        seq: Option<i64>,
    },
    Put {
        value: Vec<u8>,
        mutable: Option<OwnedPutMutable>,
        token: Vec<u8>,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnedReplyItem {
    Mutable {
        key: [u8; mutable::PUBLIC_KEY_LEN],
        signature: [u8; mutable::SIGNATURE_LEN],
        seq: i64,
        value: Vec<u8>,
    },
    Immutable {
        value: Vec<u8>,
    },
    SequenceOnly {
        seq: i64,
    },
}
#[derive(Debug)]
pub struct OwnedReply {
    pub id: NodeId,
    pub nodes: Vec<Contact>,
    pub token: Option<Vec<u8>>,
    pub peers: Vec<SocketAddr>,
    pub item: Option<OwnedReplyItem>,
}

impl OwnedQuery {
    /// Encode owned request data without granting any network authority.
    pub fn encode(
        &self,
        transaction: &[u8],
        id: NodeId,
        want: Option<krpc::Want>,
        limits: crate::protocol::bencode::Limits,
        max_nodes: usize,
        max_peers: usize,
    ) -> Result<Vec<u8>, krpc::Error> {
        use crate::protocol::bencode::{self, Node as BNode, Value};
        use krpc::{Body, Message};
        use std::collections::BTreeMap;
        fn bytes(value: &[u8]) -> BNode<'_> {
            BNode::new(Value::Bytes(value))
        }
        let mut arguments = BTreeMap::from([(b"id".as_slice(), bytes(&id.0))]);
        let method: &[u8] = match self {
            Self::Ping => b"ping",
            Self::FindNode(target) => {
                arguments.insert(b"target", bytes(&target.0));
                b"find_node"
            }
            Self::GetPeers(hash) => {
                arguments.insert(b"info_hash", bytes(hash));
                b"get_peers"
            }
            Self::AnnouncePeer { hash, port, token } => {
                arguments.insert(b"info_hash", bytes(hash));
                arguments.insert(b"port", BNode::new(Value::Integer(i64::from(*port))));
                arguments.insert(b"token", bytes(token));
                b"announce_peer"
            }
            Self::Get { target, seq } => {
                arguments.insert(b"target", bytes(&target.0));
                if let Some(seq) = seq {
                    if *seq < 0 {
                        return Err(krpc::Error::InvalidField("seq"));
                    }
                    arguments.insert(b"seq", BNode::new(Value::Integer(*seq)));
                }
                b"get"
            }
            Self::Put {
                value,
                mutable,
                token,
            } => {
                if value.len() > mutable::MAX_VALUE_BYTES {
                    return Err(krpc::Error::InvalidField("v"));
                }
                let value_node = bencode::decode(value, mutable::BEP44_VALUE_LIMITS)
                    .map_err(|_| krpc::Error::InvalidField("v"))?;
                let canonical = bencode::encode(&value_node, mutable::BEP44_VALUE_LIMITS)
                    .map_err(|_| krpc::Error::InvalidField("v"))?;
                if canonical.as_slice() != value.as_slice() {
                    return Err(krpc::Error::InvalidField("v"));
                }
                arguments.insert(b"token", bytes(token));
                arguments.insert(b"v", value_node);
                if let Some(m) = mutable {
                    if m.seq < 0 {
                        return Err(krpc::Error::InvalidField("seq"));
                    }
                    if m.cas.is_some_and(|c| c < 0) {
                        return Err(krpc::Error::InvalidField("cas"));
                    }
                    if m.salt.len() > mutable::MAX_SALT_BYTES {
                        return Err(krpc::Error::InvalidField("salt"));
                    }
                    arguments.insert(b"k", bytes(&m.key));
                    arguments.insert(b"sig", bytes(&m.sig));
                    arguments.insert(b"seq", BNode::new(Value::Integer(m.seq)));
                    if !m.salt.is_empty() {
                        arguments.insert(b"salt", bytes(&m.salt));
                    }
                    if let Some(cas) = m.cas {
                        arguments.insert(b"cas", BNode::new(Value::Integer(cas)));
                    }
                }
                b"put"
            }
        };
        if matches!(
            self,
            Self::FindNode(_) | Self::GetPeers(_) | Self::Get { .. }
        ) && let Some(want) = want
        {
            if !want.ipv4 && !want.ipv6 {
                return Err(krpc::Error::InvalidField("want"));
            }
            let mut families = Vec::new();
            if want.ipv4 {
                families.push(bytes(b"n4"));
            }
            if want.ipv6 {
                families.push(bytes(b"n6"));
            }
            arguments.insert(b"want", BNode::new(Value::List(families)));
        }
        Message::new(
            transaction,
            Body::ReadOnlyQuery {
                method,
                arguments: BNode::new(Value::Dictionary(arguments)),
            },
            None,
            max_nodes,
            max_peers,
        )
        .and_then(|m| m.encode(limits))
    }
}
