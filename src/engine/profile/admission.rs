//! Metainfo parsing and fixed admission policy.
use super::{AdmissionError, AdmissionLimit, META_LIMITS};
use crate::protocol::metainfo::{Layout, Metainfo, MetainfoView, OwnedMetainfo};

pub fn parse<'a>(bytes: &'a [u8]) -> Result<Metainfo<'a>, AdmissionError> {
    let meta = Metainfo::parse(bytes, META_LIMITS).map_err(AdmissionError::Metainfo)?;
    validate_metainfo(meta.view())?;
    Ok(meta)
}

pub fn parse_owned(bytes: &[u8]) -> Result<OwnedMetainfo, AdmissionError> {
    let meta = OwnedMetainfo::parse(bytes, META_LIMITS).map_err(AdmissionError::Metainfo)?;
    validate_metainfo(meta.view())?;
    Ok(meta)
}

pub(in crate::engine) fn parse_info(
    bytes: Vec<u8>,
    info_start: usize,
) -> Result<crate::protocol::metainfo::InfoMetainfo, AdmissionError> {
    let info =
        crate::protocol::metainfo::InfoMetainfo::parse_wrapped(bytes, info_start, META_LIMITS)
            .map_err(AdmissionError::Metainfo)?;
    validate_layout(info.layout())?;
    Ok(info)
}

pub(in crate::engine) fn validate_metainfo(meta: MetainfoView<'_>) -> Result<(), AdmissionError> {
    if meta.v2_hashes().len() * 32 > super::MAX_META {
        return Err(AdmissionError::Metainfo(
            crate::protocol::metainfo::Error::MetadataLimit,
        ));
    }
    validate_layout(meta.layout())
}

fn validate_layout(layout: &Layout<'_>) -> Result<(), AdmissionError> {
    for (exceeded, resource) in [
        (
            layout.piece_count() > super::MAX_PIECES,
            AdmissionLimit::Pieces,
        ),
        (
            layout.piece_length() > super::MAX_PIECE_LEN,
            AdmissionLimit::PieceBytes,
        ),
        (
            layout
                .files()
                .iter()
                .filter(|file| file.kind() == crate::protocol::metainfo::FileKind::Data)
                .count()
                > super::MAX_FILES,
            AdmissionLimit::Files,
        ),
    ] {
        if exceeded {
            return Err(AdmissionError::ResourceLimit(resource));
        }
    }
    Ok(())
}
