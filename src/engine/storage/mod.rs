//! File-backed and S3 object-backed piece/block storage. One bounded writer task owns
//! each destination; only hash matches after completed writes become available.

pub(in crate::engine) mod assembly;
pub mod object;
pub mod remote;
pub(in crate::engine) mod writer;

pub(in crate::engine) fn layer_width(file_length: u64, piece_length: u32) -> u32 {
    file_length
        .min(u64::from(piece_length))
        .div_ceil(crate::protocol::merkle::BLOCK_LENGTH as u64)
        .next_power_of_two() as u32
}
