// Exercise private proof construction without widening the library API.
mod protocol {
    #[path = "../../src/protocol/merkle.rs"]
    pub mod merkle;
}

#[path = "protocol/bencode.rs"]
mod bencode;
#[path = "protocol/bep44.rs"]
mod bep44;
#[path = "protocol/codecs.rs"]
mod codecs;
#[path = "protocol/compact.rs"]
mod compact;
#[path = "protocol/holepunch.rs"]
mod holepunch;
#[path = "protocol/identity.rs"]
mod identity;
#[path = "protocol/krpc.rs"]
mod krpc;
#[path = "protocol/lsd.rs"]
mod lsd;
#[path = "protocol/metadata.rs"]
mod metadata;
#[path = "protocol/mse.rs"]
mod mse;
#[path = "protocol/nat_pmp.rs"]
mod nat_pmp;
#[path = "protocol/priority.rs"]
mod priority;
#[path = "protocol/resume.rs"]
mod resume;
#[path = "protocol/s3.rs"]
mod s3;
#[path = "protocol/upnp.rs"]
mod upnp;
#[path = "protocol/utp.rs"]
mod utp;
#[path = "protocol/v2.rs"]
mod v2;
