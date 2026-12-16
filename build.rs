use std::{fs, path::Path, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let version = env!("CARGO_PKG_VERSION");
    let target = std::env::var("TARGET").unwrap_or_default();

    let mut details = Vec::new();
    if let Some((hash, date)) = git_info() {
        details.push(hash);
        if let Some(date) = date {
            details.push(date);
        }
    } else if let Some(hash) = vcs_info_hash() {
        details.push(hash);
    }
    if !target.is_empty() {
        details.push(target);
    }

    let full = if details.is_empty() {
        version.to_owned()
    } else {
        format!("{version} ({})", details.join(" "))
    };
    println!("cargo:rustc-env=SPILL_VERSION={full}");
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn git_info() -> Option<(String, Option<String>)> {
    let head = git(&["rev-parse", "--git-path", "HEAD"])?;
    if Path::new(&head).exists() {
        println!("cargo:rerun-if-changed={head}");
    }
    if let Some(reference) = git(&["symbolic-ref", "-q", "HEAD"]) {
        if let Some(path) = git(&["rev-parse", "--git-path", &reference])
            && Path::new(&path).exists()
        {
            println!("cargo:rerun-if-changed={path}");
        }
        if let Some(packed) = git(&["rev-parse", "--git-path", "packed-refs"])
            && Path::new(&packed).exists()
        {
            println!("cargo:rerun-if-changed={packed}");
        }
    }
    let hash = git(&["rev-parse", "--short=9", "HEAD"])?;
    let date = git(&["show", "-s", "--format=%cs", "HEAD"]);
    Some((hash, date))
}

fn vcs_info_hash() -> Option<String> {
    let path = Path::new(".cargo_vcs_info.json");
    if !path.exists() {
        return None;
    }
    println!("cargo:rerun-if-changed=.cargo_vcs_info.json");
    let content = fs::read_to_string(path).ok()?;
    let after_key = content.split_once("\"sha1\"")?.1;
    let after_colon = after_key.split_once(':')?.1;
    let after_quote = after_colon.split_once('"')?.1;
    let sha = after_quote.split_once('"')?.0;
    let short = sha.get(..9).unwrap_or(sha);
    (!short.is_empty() && short.bytes().all(|b| b.is_ascii_hexdigit())).then(|| short.to_owned())
}
