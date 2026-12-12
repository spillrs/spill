//! File selection projected onto indivisible, hash-verified pieces.
//! This is a scheduling plan, not storage authority or a durable checkpoint.
use crate::protocol::metainfo::{FileKind, Layout};
use std::io;

/// Priorities are ordered for scheduling; a boundary piece takes the maximum
/// priority of the data files it overlaps. Padding has no selectable content.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum FilePriority {
    Skip,
    #[default]
    Normal,
    High,
}

/// Immutable, bounded by the metainfo's file and piece counts. Rebuild after a
/// selection change, then replace only at an owner scheduling boundary.
#[derive(Clone, Debug)]
pub struct FileSelection {
    files: Vec<FilePriority>,
    pieces: Vec<FilePriority>,
    wanted_bytes: u64,
}
impl FileSelection {
    /// Empty priorities select every data file at normal priority.
    /// Otherwise, validate and apply the explicit manifest priorities.
    pub fn from_priorities(layout: &Layout<'_>, priorities: &[FilePriority]) -> io::Result<Self> {
        if priorities.is_empty() {
            Ok(Self::all(layout))
        } else {
            Self::new(layout, priorities)
        }
    }

    /// Indices follow `Layout::files`, including padding entries (which must be
    /// Skip). Reject a mismatched manifest rather than silently selecting files.
    pub fn new(layout: &Layout<'_>, priorities: &[FilePriority]) -> io::Result<Self> {
        if priorities.len() != layout.files().len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "file priority count does not match the manifest",
            ));
        }
        let mut selection = Self {
            files: priorities.to_vec(),
            pieces: vec![FilePriority::Skip; layout.piece_count() as usize],
            wanted_bytes: 0,
        };
        let piece_length = u64::from(layout.piece_length());
        for (file, &priority) in layout.files().iter().zip(priorities) {
            if file.kind() == FileKind::Padding {
                if priority != FilePriority::Skip {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "padding files cannot be selected",
                    ));
                }
                continue;
            }
            if priority == FilePriority::Skip {
                continue;
            }
            selection.wanted_bytes += file.length();
            if file.length() == 0 {
                continue;
            }
            let first = (file.offset() / piece_length) as usize;
            let end = (file.offset() + file.length()).div_ceil(piece_length) as usize;
            for piece in &mut selection.pieces[first..end] {
                *piece = (*piece).max(priority);
            }
        }
        Ok(selection)
    }

    /// Select only the BEP 53 inclusive file-index ranges at normal priority.
    /// Indices match `Layout::files`, including padding (which stays skipped).
    /// Clip ranges to the manifest and ignore out-of-manifest indices. Empty
    /// (descending) ranges select nothing. Range spans are never expanded.
    pub fn select_only(layout: &Layout<'_>, ranges: &[std::ops::RangeInclusive<u32>]) -> Self {
        let mut priorities = vec![FilePriority::Skip; layout.files().len()];
        for range in ranges {
            let start = *range.start() as usize;
            let end = (u64::from(*range.end()) + 1).min(priorities.len() as u64) as usize;
            if start >= end {
                continue;
            }
            for (file, priority) in layout.files()[start..end]
                .iter()
                .zip(&mut priorities[start..end])
            {
                if file.kind() == FileKind::Data {
                    *priority = FilePriority::Normal;
                }
            }
        }
        Self::new(layout, &priorities).expect("matching manifest and padding priorities")
    }

    pub fn all(layout: &Layout<'_>) -> Self {
        Self::from_fn(layout, |_, _| FilePriority::Normal)
    }

    /// Build a selection by choosing a priority for each data file.
    /// Padding entries are automatically kept at `FilePriority::Skip`.
    pub fn from_fn(
        layout: &Layout<'_>,
        mut f: impl FnMut(usize, &crate::protocol::metainfo::File<'_>) -> FilePriority,
    ) -> Self {
        let priorities: Vec<_> = layout
            .files()
            .iter()
            .enumerate()
            .map(|(index, file)| match file.kind() {
                FileKind::Data => f(index, file),
                FileKind::Padding => FilePriority::Skip,
            })
            .collect();
        Self::new(layout, &priorities).expect("matching manifest and padding priorities")
    }

    pub fn file_priorities(&self) -> &[FilePriority] {
        &self.files
    }

    pub(in crate::engine) fn piece_priorities(&self) -> &[FilePriority] {
        &self.pieces
    }

    /// Selected data bytes only, excluding skipped boundary bytes and padding.
    pub fn wanted_bytes(&self) -> u64 {
        self.wanted_bytes
    }

    /// Selected data bytes covered by a particular piece, excluding boundary
    /// bytes belonging to skipped files and synthesized padding.
    pub(in crate::engine) fn piece_wanted_bytes(&self, layout: &Layout<'_>, index: u32) -> u64 {
        layout
            .piece_range(index)
            .and_then(|range| layout.segments(range))
            .into_iter()
            .flatten()
            .filter(|segment| {
                segment.kind == FileKind::Data
                    && self.files[segment.file_index] != FilePriority::Skip
            })
            .map(|segment| segment.length)
            .sum()
    }

    pub fn verified_bytes(&self, layout: &Layout<'_>, verified: &[u8]) -> u64 {
        self.pieces
            .iter()
            .enumerate()
            .filter(|(index, _)| verified_piece(verified, *index))
            .map(|(index, _)| self.piece_wanted_bytes(layout, index as u32))
            .sum()
    }

    /// All selected content is covered by verified pieces. Bits are MSB-first,
    /// just like peer bitfields and resume checkpoints; missing bytes are false.
    /// This never fabricates membership for a skipped piece.
    pub(in crate::engine) fn is_complete(&self, verified: &[u8]) -> bool {
        self.pieces.iter().enumerate().all(|(index, priority)| {
            *priority == FilePriority::Skip || verified_piece(verified, index)
        })
    }
}

/// Verified data bytes for each manifest entry, indexed like `Layout::files`.
/// Padding and empty entries report zero; boundary pieces contribute only the
/// bytes overlapping each file. Bits are MSB-first, matching peer bitfields
/// and resume checkpoints.
pub fn file_verified_bytes(layout: &Layout<'_>, verified: &[u8]) -> Vec<u64> {
    file_verified_bytes_by(layout, |index| verified_piece(verified, index))
}

/// Verified data bytes for each manifest entry from a piece-indexed boolean
/// map such as [`crate::engine::TorrentProgress::verified_piece_map`].
pub fn file_verified_bytes_from_map(layout: &Layout<'_>, verified: &[bool]) -> Vec<u64> {
    file_verified_bytes_by(layout, |index| {
        verified.get(index).copied().unwrap_or(false)
    })
}

fn file_verified_bytes_by(layout: &Layout<'_>, has_piece: impl Fn(usize) -> bool) -> Vec<u64> {
    let piece_length = u64::from(layout.piece_length());
    let total_length = layout.total_length();
    layout
        .files()
        .iter()
        .map(|file| {
            if file.kind() == FileKind::Padding || file.length() == 0 {
                return 0;
            }
            let file_start = file.offset();
            let file_end = file_start + file.length();
            let first = (file_start / piece_length) as usize;
            let end = file_end.div_ceil(piece_length) as usize;
            let mut sum = 0u64;
            for piece in first..end {
                if !has_piece(piece) {
                    continue;
                }
                let piece_start = piece as u64 * piece_length;
                let piece_end = (piece_start + piece_length).min(total_length);
                let overlap_start = file_start.max(piece_start);
                let overlap_end = file_end.min(piece_end);
                sum += overlap_end.saturating_sub(overlap_start);
            }
            sum
        })
        .collect()
}

fn verified_piece(verified: &[u8], index: usize) -> bool {
    verified
        .get(index / 8)
        .is_some_and(|byte| byte & (0x80 >> (index % 8)) != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::bencode::Limits;
    use crate::protocol::metainfo::Metainfo;

    fn sample_v1_multifile() -> Vec<u8> {
        // Piece length 16384; three files: 20000 bytes (pieces 0..=1), 0 bytes, 10000 bytes (piece 1).
        let pieces = vec![0u8; 40];
        let mut out = Vec::new();
        out.extend_from_slice(b"d4:infod5:filesl");
        out.extend_from_slice(b"d6:lengthi20000e4:pathl1:aee");
        out.extend_from_slice(b"d6:lengthi0e4:pathl5:emptyee");
        out.extend_from_slice(b"d6:lengthi10000e4:pathl1:bee");
        out.extend_from_slice(b"e4:name4:test12:piece lengthi16384e6:pieces40:");
        out.extend_from_slice(&pieces);
        out.extend_from_slice(b"ee");
        out
    }

    #[test]
    fn file_verified_bytes_handles_boundaries_and_empty_files() {
        let bytes = sample_v1_multifile();
        let meta = Metainfo::parse(&bytes, Limits::default()).unwrap();
        let layout = meta.layout();

        // Only piece 0 verified: first 16384 bytes of file a, 0 of empty, 0 of file b.
        assert_eq!(
            file_verified_bytes(layout, &[0b1000_0000]),
            vec![16384, 0, 0]
        );
        assert_eq!(
            file_verified_bytes_from_map(layout, &[true, false]),
            vec![16384, 0, 0]
        );

        // Only piece 1 verified: remaining 3616 bytes of file a, 0 of empty, all 10000 bytes of file b.
        assert_eq!(
            file_verified_bytes(layout, &[0b0100_0000]),
            vec![3616, 0, 10000]
        );
        assert_eq!(
            file_verified_bytes_from_map(layout, &[false, true]),
            vec![3616, 0, 10000]
        );

        // Both pieces verified.
        assert_eq!(
            file_verified_bytes(layout, &[0b1100_0000]),
            vec![20000, 0, 10000]
        );
        assert_eq!(
            file_verified_bytes_from_map(layout, &[true, true]),
            vec![20000, 0, 10000]
        );
    }
}
