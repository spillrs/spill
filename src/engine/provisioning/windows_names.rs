use std::{
    collections::BTreeSet,
    fs::File,
    io,
    os::windows::ffi::OsStrExt,
    path::{Component, Prefix},
};
use win_text_sys::{Case, compare_string_ordinal};

const MAX_PATH: usize = 259;

fn path_error(path: &str, message: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("payload {path}: {message}"),
    )
}

pub(super) fn validate<'a>(paths: impl Iterator<Item = &'a str>) -> io::Result<()> {
    let mut names = Vec::new();
    let mut directories = BTreeSet::new();
    for path in paths {
        let wide: Vec<_> = path.encode_utf16().collect();
        if wide.len() > MAX_PATH {
            return Err(path_error(path, "exceeds the Win32 path limit"));
        }
        for component in path.split('/') {
            let stem = component
                .split('.')
                .next()
                .expect("path component")
                .trim_end_matches(' ');
            let upper = stem.to_ascii_uppercase();
            let device = matches!(
                upper.as_str(),
                "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
            ) || upper
                .strip_prefix("COM")
                .or_else(|| upper.strip_prefix("LPT"))
                .is_some_and(|suffix| {
                    matches!(
                        suffix,
                        "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                    )
                });
            if device
                || component.ends_with(['.', ' '])
                || component.bytes().any(|b| b < 32 || b"<>\"|?*".contains(&b))
            {
                return Err(path_error(path, "invalid Windows filename"));
            }
        }
        names.push((wide, path));
        for (index, _) in path.match_indices('/') {
            directories.insert(&path[..index]);
        }
    }
    names.extend(
        directories
            .into_iter()
            .map(|path| (path.encode_utf16().collect(), path)),
    );
    names.sort_unstable_by(|a, b| compare(&a.0, &b.0));
    for pair in names.windows(2) {
        if compare(&pair[0].0, &pair[1].0).is_eq() {
            return Err(path_error(
                pair[1].1,
                "aliases another Windows payload path",
            ));
        }
    }
    Ok(())
}

pub(super) fn compare(a: &[u16], b: &[u16]) -> std::cmp::Ordering {
    compare_string_ordinal(a, b, Case::Insensitive).expect("bounded UTF-16 paths")
}

pub(super) fn check_root<'a>(
    root: &File,
    paths: impl Iterator<Item = &'a str>,
    writable: bool,
) -> io::Result<()> {
    let resolved = winx::file::get_file_path(root)?;
    let Some(Component::Prefix(prefix)) = resolved.components().next() else {
        return Err(super::invalid("expected a local Windows destination drive"));
    };
    let prefix_len = match prefix.kind() {
        Prefix::Disk(_) => 0,
        Prefix::VerbatimDisk(_) => 4,
        _ => return Err(super::invalid("expected a local Windows destination drive")),
    };
    let (last, length) = resolved
        .as_os_str()
        .encode_wide()
        .fold((0, 0), |(_, n), unit| (unit, n + 1));
    let root_len = length - prefix_len + usize::from(last != b'\\' as u16);
    let suffix_len = if writable { ".part".len() } else { 0 };
    for path in paths {
        if root_len + path.encode_utf16().count() + suffix_len > MAX_PATH {
            return Err(path_error(
                path,
                "destination and payload exceed the Win32 path limit",
            ));
        }
    }
    Ok(())
}
