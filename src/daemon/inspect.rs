//! Offline inspection of untrusted metainfo and magnet links.
use crate::encoding::{hex_bytes, hex_key};
use serde_json::{Value, json};
use spill::protocol::{
    bencode::{Node, Value as Bencode},
    identity::TorrentIdentity,
    magnet::{self, Magnet, MutableMagnet},
    metainfo::{FileKind, Metainfo},
};
use std::io::{self, Read};

#[derive(clap::Args)]
pub struct Arguments {
    /// Local .torrent path, magnet link, or - to read metainfo from stdin.
    source: String,
}

pub fn run(args: &Arguments, json: bool, color: clap::ColorChoice) -> io::Result<()> {
    let data = if args
        .source
        .get(..7)
        .is_some_and(|s| s.eq_ignore_ascii_case("magnet:"))
    {
        let limits = magnet::Limits::default();
        match Magnet::parse(&args.source, limits) {
            Ok(magnet) => {
                let mut data = identity(magnet.info_hash());
                data["kind"] = json!("magnet");
                data["name"] = magnet.display_name().map(String::from_utf8_lossy).into();
                if let Ok(mutable) = MutableMagnet::parse(&args.source, limits) {
                    data["public_key"] = json!(hex_key(*mutable.public_key()));
                    if !mutable.salt().is_empty() {
                        data["salt"] = json!(hex_bytes(mutable.salt()));
                    }
                    data["dht_target"] = json!(hex_key(mutable.target().0));
                }
                data["parameters"] = params_json(magnet.parameters());
                data
            }
            Err(magnet::Error::MissingHash) => match MutableMagnet::parse(&args.source, limits) {
                Ok(mutable) => {
                    let mut data = json!({
                        "kind": "mutable_magnet",
                        "public_key": hex_key(*mutable.public_key()),
                        "dht_target": hex_key(mutable.target().0),
                        "name": mutable.display_name().map(String::from_utf8_lossy),
                        "parameters": params_json(mutable.parameters()),
                    });
                    if !mutable.salt().is_empty() {
                        data["salt"] = json!(hex_bytes(mutable.salt()));
                    }
                    data
                }
                Err(magnet::Error::MissingPublicKey) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        magnet::Error::MissingHash,
                    ));
                }
                Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
            },
            Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
        }
    } else {
        let input: Box<dyn Read> = if args.source == "-" {
            Box::new(io::stdin())
        } else {
            Box::new(std::fs::File::open(&args.source)?)
        };
        let limits = spill::engine::profile::META_LIMITS;
        let mut bytes = Vec::new();
        input
            .take(limits.max_input_len as u64 + 1)
            .read_to_end(&mut bytes)?;
        let meta = Metainfo::parse(&bytes, limits)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let layout = meta.layout();
        let mut data = identity(meta.info_hash());
        data["kind"] = json!("metainfo");
        data["name"] = json!(String::from_utf8_lossy(meta.name()));
        data["private"] = json!(meta.is_private());
        data["multi_file"] = json!(layout.is_multi_file());
        data["total_bytes"] = json!(layout.total_length());
        data["data_bytes"] = json!(
            layout
                .files()
                .iter()
                .filter(|f| f.kind() == FileKind::Data)
                .map(|f| f.length())
                .sum::<u64>()
        );
        data["piece_length"] = json!(layout.piece_length());
        data["piece_count"] = json!(layout.piece_count());
        data["layers_pending"] = json!(meta.layers_pending());
        data["files"] = layout.files().iter().enumerate().map(|(index, file)| json!({
            "index": index,
            "path": file.path().iter().map(|p| String::from_utf8_lossy(p)).collect::<Vec<_>>().join("/"),
            "length": file.length(),
            "offset": file.offset(),
            "padding": file.kind() == FileKind::Padding,
        })).collect();
        for (key, field) in [
            ("announce", "announce"),
            ("announce-list", "announce_list"),
            ("url-list", "url_list"),
            ("httpseeds", "httpseeds"),
            ("comment", "comment"),
            ("created by", "created_by"),
            ("creation date", "creation_date"),
        ] {
            if let Some(node) = meta.document().get(key.as_bytes()) {
                data[field] = value(node);
            }
        }
        if let Some(node) = meta
            .document()
            .get(b"info")
            .expect("validated info")
            .get(b"source")
        {
            data["source"] = value(node);
        }
        data
    };
    if json {
        println!(
            "{}",
            serde_json::to_string(&data).map_err(io::Error::other)?
        );
    } else {
        print_summary(&data, crate::cli::Paint::stdout(color));
    }
    Ok(())
}

fn clean(value: &str) -> String {
    value
        .chars()
        .map(|c| if c.is_control() { '\u{FFFD}' } else { c })
        .collect()
}

fn print_summary(data: &Value, paint: crate::cli::Paint) {
    let kind = data["kind"].as_str().unwrap_or("");
    if let Some(name) = data["name"].as_str() {
        println!("{:<16} {}", paint.dim("Name:"), paint.bold(clean(name)));
    }
    if kind == "mutable_magnet" {
        println!("{:<16} mutable magnet", paint.dim("Kind:"));
        println!(
            "{:<16} {}",
            paint.dim("Public key:"),
            paint.cyan(data["public_key"].as_str().unwrap_or(""))
        );
        if let Some(salt) = data["salt"].as_str() {
            println!("{:<16} {}", paint.dim("Salt:"), paint.cyan(salt));
        }
        println!(
            "{:<16} {}",
            paint.dim("DHT target:"),
            paint.cyan(data["dht_target"].as_str().unwrap_or(""))
        );
        print_magnet_params(data, paint);
        return;
    }
    println!(
        "{:<16} {}",
        paint.dim("Info hash:"),
        paint.cyan(data["info_hash"].as_str().unwrap_or(""))
    );
    println!(
        "{:<16} {}",
        paint.dim("Format:"),
        data["format"].as_str().unwrap_or("")
    );
    if let Some(v1) = data["v1"].as_str() {
        println!("{:<16} {}", paint.dim("SHA-1:"), paint.cyan(v1));
    }
    if let Some(v2) = data["v2"].as_str() {
        println!("{:<16} {}", paint.dim("SHA-256:"), paint.cyan(v2));
    }
    if let Some(pubkey) = data["public_key"].as_str() {
        println!("{:<16} {}", paint.dim("Public key:"), paint.cyan(pubkey));
    }
    if let Some(salt) = data["salt"].as_str() {
        println!("{:<16} {}", paint.dim("Salt:"), paint.cyan(salt));
    }
    if let Some(target) = data["dht_target"].as_str() {
        println!("{:<16} {}", paint.dim("DHT target:"), paint.cyan(target));
    }
    if kind == "magnet" {
        print_magnet_params(data, paint);
        return;
    }
    println!(
        "{:<16} {}",
        paint.dim("Private:"),
        if data["private"] == true {
            paint.yellow("yes")
        } else {
            paint.dim("no")
        }
    );
    let data_bytes = data["data_bytes"].as_u64().unwrap_or(0);
    let total_bytes = data["total_bytes"].as_u64().unwrap_or(0);
    if data_bytes != total_bytes {
        println!(
            "{:<16} {} {}",
            paint.dim("Size:"),
            crate::cli::human_bytes(data_bytes),
            paint.dim(format!(
                "({} with padding)",
                crate::cli::human_bytes(total_bytes)
            ))
        );
    } else {
        println!(
            "{:<16} {}",
            paint.dim("Size:"),
            crate::cli::human_bytes(data_bytes)
        );
    }
    println!(
        "{:<16} {} × {}",
        paint.dim("Pieces:"),
        data["piece_count"],
        crate::cli::human_bytes(data["piece_length"].as_u64().unwrap_or(0))
    );
    if let Some(files) = data["files"].as_array() {
        let data_files = files.iter().filter(|f| f["padding"] != true).count();
        let padding_files = files.len() - data_files;
        if padding_files > 0 {
            println!(
                "{:<16} {data_files} {}",
                paint.dim("Files:"),
                paint.dim(format!("({padding_files} padding)"))
            );
        } else {
            println!("{:<16} {data_files}", paint.dim("Files:"));
        }
        for file in files.iter().take(20) {
            let padding = file["padding"] == true;
            let index = file["index"].as_u64().unwrap_or(0);
            let length = crate::cli::human_bytes(file["length"].as_u64().unwrap_or(0));
            let path = clean(file["path"].as_str().unwrap_or(""));
            if padding {
                println!(
                    "  {:>4}  {:>10}  {} {}",
                    paint.dim(index),
                    paint.dim(length),
                    paint.dim(path),
                    paint.dim("[padding]")
                );
            } else {
                println!("  {:>4}  {:>10}  {path}", paint.dim(index), length);
            }
        }
        if files.len() > 20 {
            println!(
                "  {}",
                paint.dim(format!(
                    "… {} more (use --json for full list)",
                    files.len() - 20
                ))
            );
        }
    }
    if let Some(announce) = data["announce"].as_str() {
        println!(
            "{:<16} {}",
            paint.dim("Tracker:"),
            paint.cyan(clean(announce))
        );
    }
    if let Some(comment) = data["comment"].as_str() {
        println!("{:<16} {}", paint.dim("Comment:"), clean(comment));
    }
    if let Some(source) = data["source"].as_str() {
        println!("{:<16} {}", paint.dim("Source:"), clean(source));
    }
}

fn params_json(parameters: &[magnet::Parameter]) -> Value {
    parameters
        .iter()
        .map(|p| {
            json!({
                "key": String::from_utf8_lossy(p.key()),
                "value": String::from_utf8_lossy(p.value()),
            })
        })
        .collect()
}

fn print_magnet_params(data: &Value, paint: crate::cli::Paint) {
    let params = data["parameters"].as_array().map_or(0, Vec::len);
    println!("{:<16} {params}", paint.dim("Parameters:"));
    if let Some(list) = data["parameters"].as_array() {
        for p in list {
            let key = p["key"].as_str().unwrap_or("");
            if matches!(key, "tr" | "ws" | "so") {
                println!(
                    "  {}={}",
                    paint.dim(key),
                    paint.cyan(clean(p["value"].as_str().unwrap_or("")))
                );
            }
        }
    }
}

fn identity(hash: TorrentIdentity) -> Value {
    json!({
        "info_hash": hash.to_string(),
        "format": match hash {
            TorrentIdentity::V1(_) => "v1",
            TorrentIdentity::V2(_) => "v2",
            TorrentIdentity::Hybrid(..) => "hybrid",
        },
        "v1": hash.v1().map(|h| h.to_string()),
        "v2": hash.v2().map(|h| h.to_string()),
    })
}

fn value(node: &Node<'_>) -> Value {
    match node.value() {
        Bencode::Bytes(bytes) => json!(String::from_utf8_lossy(bytes)),
        Bencode::Integer(n) => json!(n),
        Bencode::List(nodes) => nodes.iter().map(value).collect(),
        Bencode::Dictionary(entries) => Value::Object(
            entries
                .iter()
                .map(|(key, node)| (String::from_utf8_lossy(key).into_owned(), value(node)))
                .collect(),
        ),
    }
}
