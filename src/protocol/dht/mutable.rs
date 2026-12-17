//! Pure BEP 44 canonical value validation, targeting, and Ed25519 sign/verify.

use std::fmt;

use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use sha1::{Digest, Sha1};

use super::NodeId;
use crate::protocol::bencode;

pub const MAX_VALUE_BYTES: usize = 1000;
pub const MAX_SALT_BYTES: usize = 64;
pub const PUBLIC_KEY_LEN: usize = 32;
pub const SIGNATURE_LEN: usize = 64;

pub const ERR_MESSAGE_TOO_BIG: i64 = 205;
pub const ERR_INVALID_SIGNATURE: i64 = 206;
pub const ERR_SALT_TOO_BIG: i64 = 207;
pub const ERR_CAS_MISMATCH: i64 = 301;
pub const ERR_SEQ_TOO_LOW: i64 = 302;

/// Value limits sized so any accepted BEP 44 `v` fits inside KRPC `d -> a/r -> v`
/// within the engine's 8-level depth and 512-node decode budgets.
pub const BEP44_VALUE_LIMITS: bencode::Limits = bencode::Limits {
    max_input_len: MAX_VALUE_BYTES,
    max_string_len: MAX_VALUE_BYTES,
    max_output_len: MAX_VALUE_BYTES,
    max_nodes: 256,
    max_depth: 5,
};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("BEP 44 value exceeds {MAX_VALUE_BYTES} bytes")]
    ValueTooBig,
    #[error("BEP 44 salt exceeds {MAX_SALT_BYTES} bytes")]
    SaltTooBig,
    #[error("BEP 44 sequence number must be non-negative")]
    NegativeSeq,
    #[error("BEP 44 value is not canonical bencode")]
    NonCanonicalValue,
    #[error("invalid BEP 44 Ed25519 signature")]
    InvalidSignature,
}

/// Validate that `raw` is a single canonical bencode value within BEP 44 bounds.
pub fn validate_canonical_value(raw: &[u8]) -> Result<(), Error> {
    if raw.len() > MAX_VALUE_BYTES {
        return Err(Error::ValueTooBig);
    }
    let node = bencode::decode(raw, BEP44_VALUE_LIMITS).map_err(|_| Error::NonCanonicalValue)?;
    let reencoded =
        bencode::encode(&node, BEP44_VALUE_LIMITS).map_err(|_| Error::NonCanonicalValue)?;
    if reencoded.as_slice() != raw {
        return Err(Error::NonCanonicalValue);
    }
    Ok(())
}

/// BEP 44 mutable target: `SHA-1(public_key || salt)`.
pub fn mutable_target(public_key: &[u8; PUBLIC_KEY_LEN], salt: &[u8]) -> NodeId {
    let mut digest = Sha1::new();
    digest.update(public_key);
    digest.update(salt);
    NodeId(digest.finalize().into())
}

/// BEP 44 immutable target: `SHA-1(raw_value)`.
pub fn immutable_target(raw_value: &[u8]) -> NodeId {
    let mut digest = Sha1::new();
    digest.update(raw_value);
    NodeId(digest.finalize().into())
}

/// BEP 44 signing buffer: `[4:salt<len>:<salt>]3:seqi<seq>e1:v<raw_value>`.
pub fn signing_payload(salt: &[u8], seq: i64, raw_value: &[u8]) -> Vec<u8> {
    let seq_text = seq.to_string();
    let salt_len_text = salt.len().to_string();
    let capacity = if salt.is_empty() {
        0
    } else {
        7 + salt_len_text.len() + salt.len()
    } + 7
        + seq_text.len()
        + 3
        + raw_value.len();
    let mut payload = Vec::with_capacity(capacity);
    if !salt.is_empty() {
        payload.extend_from_slice(b"4:salt");
        payload.extend_from_slice(salt_len_text.as_bytes());
        payload.push(b':');
        payload.extend_from_slice(salt);
    }
    payload.extend_from_slice(b"3:seqi");
    payload.extend_from_slice(seq_text.as_bytes());
    payload.extend_from_slice(b"e1:v");
    payload.extend_from_slice(raw_value);
    payload
}

/// Verify a BEP 44 mutable item's bounds, canonical encoding, and Ed25519 signature.
pub fn verify_mutable(
    public_key: &[u8; PUBLIC_KEY_LEN],
    salt: &[u8],
    seq: i64,
    raw_value: &[u8],
    signature: &[u8; SIGNATURE_LEN],
) -> bool {
    validate_mutable_parts(public_key, salt, seq, raw_value, signature).is_ok()
}

fn validate_mutable_parts(
    public_key: &[u8; PUBLIC_KEY_LEN],
    salt: &[u8],
    seq: i64,
    raw_value: &[u8],
    signature: &[u8; SIGNATURE_LEN],
) -> Result<(), Error> {
    if raw_value.len() > MAX_VALUE_BYTES {
        return Err(Error::ValueTooBig);
    }
    if salt.len() > MAX_SALT_BYTES {
        return Err(Error::SaltTooBig);
    }
    if seq < 0 {
        return Err(Error::NegativeSeq);
    }
    validate_canonical_value(raw_value)?;
    let payload = signing_payload(salt, seq, raw_value);
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(&payload, signature)
        .map_err(|_| Error::InvalidSignature)
}

/// Ed25519 signing keypair for BEP 44 mutable DHT items.
pub struct MutableKeypair {
    seed: [u8; 32],
    keypair: Ed25519KeyPair,
}

impl Clone for MutableKeypair {
    fn clone(&self) -> Self {
        Self::from_seed(self.seed)
    }
}

impl fmt::Debug for MutableKeypair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutableKeypair")
            .field("public_key", &self.public_key())
            .finish_non_exhaustive()
    }
}

impl MutableKeypair {
    pub fn from_seed(seed: [u8; 32]) -> Self {
        let keypair = Ed25519KeyPair::from_seed_unchecked(&seed).expect("32-byte Ed25519 seed");
        Self { seed, keypair }
    }

    pub fn seed(&self) -> &[u8; 32] {
        &self.seed
    }

    pub fn public_key(&self) -> [u8; PUBLIC_KEY_LEN] {
        self.keypair
            .public_key()
            .as_ref()
            .try_into()
            .expect("32-byte Ed25519 public key")
    }

    /// Sign a canonical bencoded value for `(self.public_key(), salt, seq)`.
    pub fn sign(&self, salt: &[u8], seq: i64, raw_value: &[u8]) -> Result<MutableItem, Error> {
        if raw_value.len() > MAX_VALUE_BYTES {
            return Err(Error::ValueTooBig);
        }
        if salt.len() > MAX_SALT_BYTES {
            return Err(Error::SaltTooBig);
        }
        if seq < 0 {
            return Err(Error::NegativeSeq);
        }
        validate_canonical_value(raw_value)?;
        let payload = signing_payload(salt, seq, raw_value);
        let signature: [u8; SIGNATURE_LEN] = self
            .keypair
            .sign(&payload)
            .as_ref()
            .try_into()
            .expect("64-byte Ed25519 signature");
        Ok(MutableItem {
            public_key: self.public_key(),
            salt: salt.to_vec(),
            seq,
            value: raw_value.to_vec(),
            signature,
        })
    }
}

/// Verified BEP 44 mutable item: canonical bencode within size/depth limits,
/// non-negative sequence number, bounded salt, and valid Ed25519 signature.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MutableItem {
    public_key: [u8; PUBLIC_KEY_LEN],
    salt: Vec<u8>,
    seq: i64,
    value: Vec<u8>,
    signature: [u8; SIGNATURE_LEN],
}

impl MutableItem {
    /// Validate bounds, canonical encoding, and Ed25519 signature at the boundary.
    pub fn verify_and_new(
        public_key: [u8; PUBLIC_KEY_LEN],
        salt: Vec<u8>,
        seq: i64,
        value: Vec<u8>,
        signature: [u8; SIGNATURE_LEN],
    ) -> Result<Self, Error> {
        validate_mutable_parts(&public_key, &salt, seq, &value, &signature)?;
        Ok(Self {
            public_key,
            salt,
            seq,
            value,
            signature,
        })
    }

    pub fn public_key(&self) -> &[u8; PUBLIC_KEY_LEN] {
        &self.public_key
    }

    pub fn salt(&self) -> &[u8] {
        &self.salt
    }

    pub fn seq(&self) -> i64 {
        self.seq
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn signature(&self) -> &[u8; SIGNATURE_LEN] {
        &self.signature
    }

    pub fn target(&self) -> NodeId {
        mutable_target(&self.public_key, &self.salt)
    }
}
