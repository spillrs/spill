//! Shared live-download blocks, reserved against the picker's unfinished budget.
//! A new attempt has a distinct identity; no failed attempt can fill its gaps.
use super::SharedBlock;
use crate::protocol::metainfo::{FileKind, OwnedMetainfo, hash::PieceHasher};
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    sync::{Arc, Weak},
};

use super::picker::PIECE_BYTES;
#[derive(Default)]
pub(in crate::engine) struct Epoch {
    pub(in crate::engine) assembly: Option<Arc<crate::engine::storage::assembly::Reservation>>,
}
struct Piece {
    epoch: Weak<Epoch>,
    _assembly: Option<Arc<crate::engine::storage::assembly::Reservation>>,
    range: Range<u64>,
    blocks: BTreeMap<u32, SharedBlock>,
}
pub(in crate::engine) struct Buffered {
    length: u64,
    blocks: BTreeMap<u32, SharedBlock>,
}
pub(in crate::engine) struct VerifiedPrefix {
    pub bytes: Vec<u8>,
    pub temporary_root: Option<[u8; 32]>,
}
impl Buffered {
    pub(in crate::engine) fn verified_prefix(
        self,
        meta: &OwnedMetainfo,
        index: u32,
        end: u32,
    ) -> std::io::Result<Option<VerifiedPrefix>> {
        let mut prefix = vec![0; end as usize];
        for (&offset, block) in &self.blocks {
            let from = offset as usize;
            let to = (from + block.len()).min(prefix.len());
            if from < to {
                prefix[from..to].copy_from_slice(&block[..to - from]);
            }
        }
        if !self.digest(meta, index)? {
            return Ok(None);
        }
        let root = if meta.layers_pending() && end != 0 {
            use crate::protocol::{merkle, metainfo::hash::PieceAccumulator};
            let layout = meta.layout();
            let range = layout.piece_range(index).expect("piece");
            let file = &layout.files()[layout
                .segments(range)
                .expect("piece range")
                .next()
                .expect("hybrid file segment")
                .file_index];
            let mut accumulator = PieceAccumulator::new(end as usize, false, true);
            accumulator.update(&prefix);
            let (_, leaves) = accumulator.finish();
            Some(merkle::piece_hash(
                &leaves,
                crate::engine::storage::layer_width(file.length(), layout.piece_length())
                    * merkle::BLOCK_LENGTH as u32,
            ))
        } else {
            None
        };
        Ok(Some(VerifiedPrefix {
            bytes: prefix,
            temporary_root: root,
        }))
    }
    pub(in crate::engine) fn digest(
        self,
        meta: &OwnedMetainfo,
        index: u32,
    ) -> std::io::Result<bool> {
        let mut hash = PieceHasher::new(meta, index);
        let mut offset = 0;
        for (begin, block) in self.blocks {
            zeros(&mut hash, u64::from(begin) - offset);
            hash.update(&block);
            offset = u64::from(begin) + block.len() as u64;
        }
        zeros(&mut hash, self.length - offset);
        hash.finish()
            .map(|(passed, _)| passed)
            .map_err(|error| crate::engine::profile::AdmissionError::Metainfo(error).into())
    }
}

fn zeros(hash: &mut PieceHasher, mut length: u64) {
    const ZERO: [u8; 16384] = [0; 16384];
    while length != 0 {
        let n = length.min(ZERO.len() as u64) as usize;
        hash.update(&ZERO[..n]);
        length -= n as u64;
    }
}
pub(in crate::engine) struct Live {
    pieces: HashMap<u32, Piece>,
    hashing: HashMap<u32, u64>,
    reserved: u64,
    remote: bool,
    data: Vec<Range<u64>>,
}
impl Live {
    pub(in crate::engine) fn new(meta: &OwnedMetainfo) -> Self {
        let mut offset = 0;
        let data = meta
            .layout()
            .files()
            .iter()
            .filter_map(|file| {
                let range = offset..offset + file.length();
                offset = range.end;
                (file.kind() == FileKind::Data && !range.is_empty()).then_some(range)
            })
            .collect();
        Self {
            pieces: HashMap::new(),
            hashing: HashMap::new(),
            reserved: 0,
            remote: false,
            data,
        }
    }
    pub(in crate::engine) fn remote(meta: &OwnedMetainfo) -> Self {
        Self {
            remote: true,
            ..Self::new(meta)
        }
    }
    fn fits(&self, length: u64) -> bool {
        // Remote epochs already hold a shared assembly reservation.
        self.remote || length <= PIECE_BYTES - self.reserved
    }
    pub(in crate::engine) fn prune(&mut self) {
        self.pieces.retain(|_, piece| {
            if piece.epoch.strong_count() != 0 {
                return true;
            }
            self.reserved -= piece.range.end - piece.range.start;
            false
        });
    }
    pub(in crate::engine) fn discard(&mut self, index: u32) {
        if let Some(piece) = self.pieces.remove(&index) {
            self.reserved -= piece.range.end - piece.range.start;
        }
    }
    pub(in crate::engine) fn record(
        &mut self,
        meta: &OwnedMetainfo,
        index: u32,
        offset: u32,
        epoch: &Arc<Epoch>,
        block: SharedBlock,
    ) {
        if self
            .pieces
            .get(&index)
            .is_some_and(|p| !p.epoch.ptr_eq(&Arc::downgrade(epoch)))
        {
            self.discard(index);
        }
        let range = meta
            .layout()
            .piece_range(index)
            .expect("validated live piece");
        let length = range.end - range.start;
        if !self.pieces.contains_key(&index) {
            if !self.fits(length) || self.hashing.contains_key(&index) {
                // Over-budget or already-hashing pieces are verified by disk read-back.
                return;
            }
            self.reserved += length;
            self.pieces.insert(
                index,
                Piece {
                    epoch: Arc::downgrade(epoch),
                    _assembly: epoch.assembly.clone(),
                    range,
                    blocks: BTreeMap::new(),
                },
            );
        }
        self.pieces
            .get_mut(&index)
            .expect("live piece")
            .blocks
            .insert(offset, block);
    }
    fn padding(&self, start: u64, end: u64) -> bool {
        if start == end {
            return true;
        }
        let first = self.data.partition_point(|range| range.end <= start);
        self.data.get(first).is_none_or(|range| range.start >= end)
    }
    pub(in crate::engine) fn take(
        &mut self,
        meta: &OwnedMetainfo,
        index: u32,
        epoch: &Arc<Epoch>,
    ) -> Option<Buffered> {
        let range = meta.layout().piece_range(index)?;
        let length = range.end - range.start;
        let Some(piece) = self.pieces.get(&index) else {
            if self.fits(length) && self.padding(range.start, range.end) {
                self.reserved += length;
                self.hashing.insert(index, length);
                return Some(Buffered {
                    length,
                    blocks: BTreeMap::new(),
                });
            }
            return None;
        };
        if !piece.epoch.ptr_eq(&Arc::downgrade(epoch)) {
            return None;
        }
        let mut offset = 0;
        for (&begin, block) in &piece.blocks {
            let begin = u64::from(begin);
            if begin < offset
                || begin + block.len() as u64 > length
                || !self.padding(range.start + offset, range.start + begin)
            {
                return None;
            }
            offset = begin + block.len() as u64;
        }
        if !self.padding(range.start + offset, range.end) {
            return None;
        }
        let piece = self.pieces.remove(&index).expect("live piece");
        self.hashing.insert(index, length);
        Some(Buffered {
            length,
            blocks: piece.blocks,
        })
    }
    pub(in crate::engine) fn complete(&mut self, index: u32) {
        if let Some(length) = self.hashing.remove(&index) {
            self.reserved -= length;
        }
    }
}
