//! Bounded resume records: original info-hash, exact bitfield and opaque backend
//! fingerprint. A checksum rejects torn/corrupt records; there are no migrations.
use crate::protocol::{identity::TorrentIdentity, metainfo::OwnedMetainfo};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::io;

const MAGIC: &[u8; 8] = b"SPILLR01";
// A shutdown checkpoint can contain every piece before the completion barrier.
// Only this checksummed tag attests that the file backend finished syncing.
const SYNCED: &[u8; 8] = b"SPILLS01";
/// The file backend records 40 bytes per data file, excluding virtual padding.
pub const MAX_FILES: usize = 2_000_000;
const MAX_FINGERPRINT: usize = 40 * MAX_FILES;
/// Last checkpoint's display-only counts; fingerprint validation is still required
/// before trusting any piece for download or upload admission.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ResumeProgress {
    pub verified_bytes: u64,
    pub verified_pieces: u32,
}
pub fn resume_progress(meta: &OwnedMetainfo, bytes: &[u8]) -> io::Result<ResumeProgress> {
    let resume = decode(meta, bytes)?;
    let mut progress = ResumeProgress::default();
    for index in 0..meta.layout().piece_count() {
        if resume.verified[index as usize / 8] & (0x80 >> (index % 8)) != 0 {
            let range = meta.layout().piece_range(index).expect("validated piece");
            progress.verified_bytes += range.end - range.start;
            progress.verified_pieces += 1;
        }
    }
    Ok(progress)
}
/// Display-only membership from a checksummed checkpoint. Callers must label
/// this as saved progress: fingerprints have not been checked against storage.
pub fn resume_piece_map(meta: &OwnedMetainfo, bytes: &[u8]) -> io::Result<Vec<bool>> {
    let resume = decode(meta, bytes)?;
    Ok((0..meta.layout().piece_count())
        .map(|index| resume.verified[index as usize / 8] & (0x80 >> (index % 8)) != 0)
        .collect())
}

pub struct Resume {
    pub verified: Vec<u8>,
    pub fingerprint: Vec<u8>,
}
pub fn encode(meta: &OwnedMetainfo, verified: &[u8], fingerprint: &[u8]) -> io::Result<Vec<u8>> {
    encode_checkpoint(meta, verified, fingerprint, false)
}
pub(crate) fn encode_checkpoint(
    meta: &OwnedMetainfo,
    verified: &[u8],
    fingerprint: &[u8],
    synced: bool,
) -> io::Result<Vec<u8>> {
    if fingerprint.len() > MAX_FINGERPRINT || !valid_bits(meta, verified) {
        return Err(invalid());
    }
    let mut out = Vec::with_capacity(68 + verified.len() + fingerprint.len());
    out.extend_from_slice(if synced { SYNCED } else { MAGIC });
    out.extend_from_slice(&binding(meta));
    out.extend_from_slice(&meta.layout().piece_count().to_le_bytes());
    out.extend_from_slice(&(fingerprint.len() as u32).to_le_bytes());
    out.extend_from_slice(verified);
    out.extend_from_slice(fingerprint);
    let checksum = Sha1::digest(&out);
    out.extend_from_slice(&checksum);
    Ok(out)
}
pub fn decode(meta: &OwnedMetainfo, bytes: &[u8]) -> io::Result<Resume> {
    decode_checkpoint(meta, bytes).map(|(resume, _)| resume)
}
pub(crate) fn decode_checkpoint(meta: &OwnedMetainfo, bytes: &[u8]) -> io::Result<(Resume, bool)> {
    let bits = meta.layout().piece_count().div_ceil(8) as usize;
    let synced = bytes.starts_with(SYNCED);
    if bytes.len() < 68 + bits
        || (!synced && &bytes[..8] != MAGIC)
        || bytes[8..40] != binding(meta)
        || u32::from_le_bytes(bytes[40..44].try_into().expect("header"))
            != meta.layout().piece_count()
    {
        return Err(invalid());
    }
    let length = u32::from_le_bytes(bytes[44..48].try_into().expect("header")) as usize;
    if length > MAX_FINGERPRINT
        || bytes.len() != 68 + bits + length
        || Sha1::digest(&bytes[..bytes.len() - 20])[..] != bytes[bytes.len() - 20..]
        || !valid_bits(meta, &bytes[48..48 + bits])
    {
        return Err(invalid());
    }
    Ok((
        Resume {
            verified: bytes[48..48 + bits].to_vec(),
            fingerprint: bytes[48 + bits..bytes.len() - 20].to_vec(),
        },
        synced,
    ))
}
fn binding(meta: &OwnedMetainfo) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update([match meta.info_hash() {
        TorrentIdentity::V1(_) => 1,
        TorrentIdentity::V2(_) => 2,
        TorrentIdentity::Hybrid(..) => 3,
    }]);
    hash.update([u8::from(meta.layers_pending())]);
    if let Some(v1) = meta.info_hash().v1() {
        hash.update(v1.as_bytes());
    }
    if let Some(v2) = meta.info_hash().v2() {
        hash.update(v2.as_bytes());
    }
    hash.finalize().into()
}
fn valid_bits(meta: &OwnedMetainfo, bits: &[u8]) -> bool {
    let count = meta.layout().piece_count();
    bits.len() == count.div_ceil(8) as usize
        && (count.is_multiple_of(8)
            || bits
                .last()
                .is_some_and(|b| b & ((1 << (8 - count % 8)) - 1) == 0))
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid resume record")
}
