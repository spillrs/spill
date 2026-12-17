use spill::protocol::{
    bencode::{self, Node, Value},
    dht::{
        NodeId, OwnedPutMutable, OwnedQuery,
        krpc::{Body, Error, Kind, Message, PutMutable, Query, ResponseItem, Want},
        mutable::{
            self, BEP44_VALUE_LIMITS, ERR_CAS_MISMATCH, ERR_INVALID_SIGNATURE, ERR_MESSAGE_TOO_BIG,
            ERR_SALT_TOO_BIG, ERR_SEQ_TOO_LOW, MAX_SALT_BYTES, MAX_VALUE_BYTES, MutableItem,
            MutableKeypair,
        },
    },
};
use std::collections::BTreeMap;

fn hex<const N: usize>(input: &str) -> [u8; N] {
    assert_eq!(input.len(), N * 2);
    let mut out = [0u8; N];
    let (chunks, remainder) = input.as_bytes().as_chunks::<2>();
    assert!(remainder.is_empty());
    for (slot, chunk) in out.iter_mut().zip(chunks) {
        let hi = (chunk[0] as char).to_digit(16).unwrap() as u8;
        let lo = (chunk[1] as char).to_digit(16).unwrap() as u8;
        *slot = (hi << 4) | lo;
    }
    out
}

fn bytes(value: &[u8]) -> Node<'_> {
    Node::new(Value::Bytes(value))
}

fn integer(value: i64) -> Node<'static> {
    Node::new(Value::Integer(value))
}

fn dict<'a>(entries: &[(&'a [u8], Node<'a>)]) -> Node<'a> {
    Node::new(Value::Dictionary(
        entries.iter().cloned().collect::<BTreeMap<_, _>>(),
    ))
}

#[test]
fn bep44_official_golden_vectors() {
    let pubkey = hex::<32>("77ff84905a91936367c01360803104f92432fcd904a43511876df5cdf3e7e548");
    let value = b"12:Hello World!";

    // Test 1: mutable without salt.
    let sig1 = hex::<64>(
        "305ac8aeb6c9c151fa120f120ea2cfb923564e11552d06a5d856091e5e853cff1260d3f39e4999684aa92eb73ffd136e6f4f3ecbfda0ce53a1608ecd7ae21f01",
    );
    let target1 = NodeId(hex::<20>("4a533d47ec9c7d95b1ad75f576cffc641853b750"));
    assert_eq!(
        mutable::signing_payload(b"", 1, value),
        b"3:seqi1e1:v12:Hello World!"
    );
    assert_eq!(mutable::mutable_target(&pubkey, b""), target1);
    assert!(mutable::verify_mutable(&pubkey, b"", 1, value, &sig1));
    let item1 = MutableItem::verify_and_new(pubkey, Vec::new(), 1, value.to_vec(), sig1).unwrap();
    assert_eq!(item1.target(), target1);
    assert_eq!(item1.seq(), 1);
    assert_eq!(item1.value(), value);

    // Tampered signature or sequence fails verification.
    let mut bad_sig = sig1;
    bad_sig[0] ^= 1;
    assert!(!mutable::verify_mutable(&pubkey, b"", 1, value, &bad_sig));
    assert_eq!(
        MutableItem::verify_and_new(pubkey, Vec::new(), 1, value.to_vec(), bad_sig).unwrap_err(),
        mutable::Error::InvalidSignature
    );
    assert!(!mutable::verify_mutable(&pubkey, b"", 2, value, &sig1));

    // Test 2: mutable with salt "foobar".
    let salt = b"foobar";
    let sig2 = hex::<64>(
        "6834284b6b24c3204eb2fea824d82f88883a3d95e8b4a21b8c0ded553d17d17ddf9a8a7104b1258f30bed3787e6cb896fca78c58f8e03b5f18f14951a87d9a08",
    );
    let target2 = NodeId(hex::<20>("411eba73b6f087ca51a3795d9c8c938d365e32c1"));
    assert_eq!(
        mutable::signing_payload(salt, 1, value),
        b"4:salt6:foobar3:seqi1e1:v12:Hello World!"
    );
    assert_eq!(mutable::mutable_target(&pubkey, salt), target2);
    assert!(mutable::verify_mutable(&pubkey, salt, 1, value, &sig2));
    assert!(!mutable::verify_mutable(&pubkey, b"", 1, value, &sig2));
    let item2 =
        MutableItem::verify_and_new(pubkey, salt.to_vec(), 1, value.to_vec(), sig2).unwrap();
    assert_eq!(item2.target(), target2);
    assert_eq!(item2.salt(), salt);

    // Test 3: immutable target SHA-1.
    assert_eq!(
        mutable::immutable_target(value),
        NodeId(hex::<20>("e5f96f6f38320f0f33959cb4d3d656452117aadb"))
    );
}

#[test]
fn bep44_keypair_sign_and_canonical_validation() {
    let keypair = MutableKeypair::from_seed([0x42; 32]);

    for (salt, seq, val) in [
        (b"".as_slice(), 0i64, b"12:Hello World!".as_slice()),
        (b"feed-v1", 1, b"d2:ih20:012345678901234567891:n4:teste"),
        (&[b's'; MAX_SALT_BYTES], i64::MAX, b"i42e"),
    ] {
        let item = keypair.sign(salt, seq, val).unwrap();
        assert_eq!(item.public_key(), &keypair.public_key());
        assert_eq!(item.salt(), salt);
        assert_eq!(item.seq(), seq);
        assert_eq!(item.value(), val);
        assert!(mutable::verify_mutable(
            item.public_key(),
            item.salt(),
            item.seq(),
            item.value(),
            item.signature(),
        ));
        assert_eq!(
            MutableItem::verify_and_new(
                *item.public_key(),
                item.salt().to_vec(),
                item.seq(),
                item.value().to_vec(),
                *item.signature(),
            )
            .unwrap(),
            item
        );
    }

    // Negative sequence and oversized salt/value rejected.
    assert_eq!(
        keypair.sign(b"", -1, b"i0e").unwrap_err(),
        mutable::Error::NegativeSeq
    );
    assert_eq!(
        keypair
            .sign(&[0u8; MAX_SALT_BYTES + 1], 1, b"i0e")
            .unwrap_err(),
        mutable::Error::SaltTooBig
    );
    let too_big = format!("{}:{}", MAX_VALUE_BYTES, "a".repeat(MAX_VALUE_BYTES));
    assert!(too_big.len() > MAX_VALUE_BYTES);
    assert_eq!(
        keypair.sign(b"", 1, too_big.as_bytes()).unwrap_err(),
        mutable::Error::ValueTooBig
    );

    // Non-canonical bencode rejected: unsorted keys, duplicate keys, leading-zero string length,
    // trailing bytes, and excessive nesting depth (> 5).
    for non_canonical in [
        b"d1:bi1e1:ai2ee".as_slice(),
        b"d1:ai1e1:ai2ee",
        b"01:a",
        b"i1eextra",
        b"",
        b"llllllieeeeee", // depth 6 containers
    ] {
        assert_eq!(
            mutable::validate_canonical_value(non_canonical).unwrap_err(),
            mutable::Error::NonCanonicalValue,
            "expected non-canonical rejection for {non_canonical:?}"
        );
        assert_eq!(
            keypair.sign(b"", 1, non_canonical).unwrap_err(),
            mutable::Error::NonCanonicalValue
        );
    }

    // Depth 5 value is accepted by BEP44_VALUE_LIMITS and round-trips inside KRPC CODEC (depth 8).
    let depth5 = b"llllli1eeeeee"; // 5 nested lists containing integer 1
    assert!(mutable::validate_canonical_value(depth5).is_ok());
    let item = keypair.sign(b"salt", 7, depth5).unwrap();
    let krpc_limits = bencode::Limits {
        max_input_len: 4096,
        max_output_len: 2048,
        max_string_len: 4096,
        max_nodes: 512,
        max_depth: 8,
    };
    let put_wire = OwnedQuery::Put {
        value: item.value().to_vec(),
        mutable: Some(OwnedPutMutable {
            key: *item.public_key(),
            sig: *item.signature(),
            seq: item.seq(),
            salt: item.salt().to_vec(),
            cas: Some(6),
        }),
        token: b"tok1".to_vec(),
    }
    .encode(b"tx", NodeId([1; 20]), None, krpc_limits, 8, 100)
    .unwrap();
    let parsed_put = Message::parse(&put_wire, krpc_limits, 8, 100).unwrap();
    assert!(matches!(
        parsed_put.kind(),
        Kind::Query {
            query: Query::Put { value, .. },
            ..
        } if value == depth5
    ));

    let v_node = bencode::decode(depth5, BEP44_VALUE_LIMITS).unwrap();
    let reply_wire = Message::new(
        b"tx",
        Body::Response(dict(&[
            (b"id", bytes(&[2; 20])),
            (b"k", bytes(item.public_key())),
            (b"seq", integer(item.seq())),
            (b"sig", bytes(item.signature())),
            (b"v", v_node),
        ])),
        None,
        8,
        100,
    )
    .unwrap()
    .encode(krpc_limits)
    .unwrap();
    let parsed_reply = Message::parse(&reply_wire, krpc_limits, 8, 100).unwrap();
    assert_eq!(
        parsed_reply.item().unwrap(),
        Some(ResponseItem::Mutable {
            key: *item.public_key(),
            signature: *item.signature(),
            seq: 7,
            value: depth5,
        })
    );
}

#[test]
fn krpc_bep44_queries_responses_and_rejections() {
    let keypair = MutableKeypair::from_seed([0x11; 32]);
    let item = keypair.sign(b"salt", 3, b"12:Hello World!").unwrap();
    let limits = bencode::Limits::default();

    // Get query round-trip with seq and want.
    let get_wire = OwnedQuery::Get {
        target: item.target(),
        seq: Some(2),
    }
    .encode(
        b"g1",
        NodeId([9; 20]),
        Some(Want {
            ipv4: true,
            ipv6: true,
        }),
        limits,
        8,
        100,
    )
    .unwrap();
    let parsed = Message::parse(&get_wire, limits, 8, 100).unwrap();
    assert!(matches!(
        parsed.kind(),
        Kind::Query {
            id,
            query: Query::Get {
                target,
                seq: Some(2),
                want: Some(Want {
                    ipv4: true,
                    ipv6: true
                }),
            },
        } if id == NodeId([9; 20]) && target == item.target()
    ));

    // Negative seq rejected on get query.
    let neg_get = b"d1:ad2:id20:abcdefghij01234567893:seqi-1e6:target20:mnopqrstuvwxyz123456e1:q3:get1:t2:g11:y1:qe";
    assert_eq!(
        Message::parse(neg_get, limits, 8, 100).unwrap_err(),
        Error::InvalidField("seq")
    );

    // Put query round-trips: mutable (with cas + salt) and immutable.
    let put_mut_wire = OwnedQuery::Put {
        value: item.value().to_vec(),
        mutable: Some(OwnedPutMutable {
            key: *item.public_key(),
            sig: *item.signature(),
            seq: item.seq(),
            salt: item.salt().to_vec(),
            cas: Some(2),
        }),
        token: b"tkn".to_vec(),
    }
    .encode(b"p1", NodeId([9; 20]), None, limits, 8, 100)
    .unwrap();
    let parsed = Message::parse(&put_mut_wire, limits, 8, 100).unwrap();
    assert!(matches!(
        parsed.kind(),
        Kind::Query {
            query: Query::Put {
                token: b"tkn",
                value: b"12:Hello World!",
                mutable: Some(PutMutable {
                    key,
                    sig,
                    seq: 3,
                    salt: b"salt",
                    cas: Some(2),
                }),
            },
            ..
        } if key == *item.public_key() && sig == *item.signature()
    ));

    let put_imm_wire = OwnedQuery::Put {
        value: b"12:Hello World!".to_vec(),
        mutable: None,
        token: b"tkn".to_vec(),
    }
    .encode(b"p2", NodeId([9; 20]), None, limits, 8, 100)
    .unwrap();
    let parsed = Message::parse(&put_imm_wire, limits, 8, 100).unwrap();
    assert!(matches!(
        parsed.kind(),
        Kind::Query {
            query: Query::Put {
                token: b"tkn",
                value: b"12:Hello World!",
                mutable: None,
            },
            ..
        }
    ));

    // OwnedQuery::Put::encode must reject non-canonical outbound values rather than normalizing them.
    for non_canonical in [b"d1:bi1e1:ai2ee".as_slice(), b"01:a"] {
        assert_eq!(
            OwnedQuery::Put {
                value: non_canonical.to_vec(),
                mutable: None,
                token: b"tkn".to_vec(),
            }
            .encode(b"p4", NodeId([9; 20]), None, limits, 8, 100)
            .unwrap_err(),
            Error::InvalidField("v")
        );
    }

    // Incomplete mutable field sets on put MUST fail with InvalidField (never fall back to immutable).
    let k = bytes(item.public_key());
    let sig = bytes(item.signature());
    let seq = integer(3);
    let salt = bytes(b"salt");
    let cas = integer(2);
    let incomplete_sets: Vec<Vec<(&[u8], Node<'_>)>> = vec![
        vec![(b"k", k.clone())],
        vec![(b"sig", sig.clone())],
        vec![(b"seq", seq.clone())],
        vec![(b"salt", salt.clone())],
        vec![(b"cas", cas.clone())],
        vec![(b"k", k.clone()), (b"sig", sig.clone())],
        vec![(b"k", k.clone()), (b"seq", seq.clone())],
        vec![(b"sig", sig.clone()), (b"seq", seq.clone())],
        vec![
            (b"k", k.clone()),
            (b"sig", sig.clone()),
            (b"seq", integer(-1)),
        ],
        vec![
            (b"k", k.clone()),
            (b"sig", sig.clone()),
            (b"seq", seq.clone()),
            (b"cas", integer(-1)),
        ],
    ];
    for extra in incomplete_sets {
        let mut entries = vec![
            (b"id".as_slice(), bytes(&[1; 20])),
            (b"token", bytes(b"tok")),
            (b"v", bytes(b"Hello World!")),
        ];
        entries.extend(extra);
        let raw = bencode::encode(
            &dict(&[
                (b"a", dict(&entries)),
                (b"q", bytes(b"put")),
                (b"t", bytes(b"p3")),
                (b"y", bytes(b"q")),
            ]),
            limits,
        )
        .unwrap();
        assert!(
            matches!(
                Message::parse(&raw, limits, 8, 100),
                Err(Error::InvalidField(_))
            ),
            "incomplete or negative mutable put must be rejected"
        );
    }

    // ResponseItem variants: None, Immutable, Mutable, SequenceOnly.
    let none_wire = Message::new(
        b"r0",
        Body::Response(dict(&[(b"id", bytes(&[1; 20]))])),
        None,
        8,
        100,
    )
    .unwrap()
    .encode(limits)
    .unwrap();
    assert_eq!(
        Message::parse(&none_wire, limits, 8, 100)
            .unwrap()
            .item()
            .unwrap(),
        None
    );

    let imm_wire = Message::new(
        b"r1",
        Body::Response(dict(&[
            (b"id", bytes(&[1; 20])),
            (b"v", bytes(b"Hello World!")),
        ])),
        None,
        8,
        100,
    )
    .unwrap()
    .encode(limits)
    .unwrap();
    assert_eq!(
        Message::parse(&imm_wire, limits, 8, 100)
            .unwrap()
            .item()
            .unwrap(),
        Some(ResponseItem::Immutable {
            value: b"12:Hello World!",
        })
    );

    let seq_only_wire = Message::new(
        b"r2",
        Body::Response(dict(&[(b"id", bytes(&[1; 20])), (b"seq", integer(42))])),
        None,
        8,
        100,
    )
    .unwrap()
    .encode(limits)
    .unwrap();
    assert_eq!(
        Message::parse(&seq_only_wire, limits, 8, 100)
            .unwrap()
            .item()
            .unwrap(),
        Some(ResponseItem::SequenceOnly { seq: 42 })
    );

    // Negative seq in response is rejected by Message::item().
    let neg_seq_reply = Message::new(
        b"r3",
        Body::Response(dict(&[(b"id", bytes(&[1; 20])), (b"seq", integer(-5))])),
        None,
        8,
        100,
    )
    .unwrap()
    .encode(limits)
    .unwrap();
    assert_eq!(
        Message::parse(&neg_seq_reply, limits, 8, 100)
            .unwrap()
            .item()
            .unwrap_err(),
        Error::InvalidField("seq")
    );

    // BEP 44 error codes round-trip cleanly.
    for code in [
        ERR_MESSAGE_TOO_BIG,
        ERR_INVALID_SIGNATURE,
        ERR_SALT_TOO_BIG,
        ERR_CAS_MISMATCH,
        ERR_SEQ_TOO_LOW,
    ] {
        let wire = Message::new(
            b"e1",
            Body::Error {
                code,
                message: b"err",
            },
            None,
            8,
            100,
        )
        .unwrap()
        .encode(limits)
        .unwrap();
        let parsed = Message::parse(&wire, limits, 8, 100).unwrap();
        assert!(matches!(parsed.kind(), Kind::Error { code: c, .. } if c == code));
    }
}

#[test]
fn packet_budgeting_separates_bep5_and_bep44_put() {
    let bep5_limits = bencode::Limits {
        max_input_len: 4096,
        max_output_len: 1024,
        max_string_len: 4096,
        max_nodes: 512,
        max_depth: 8,
    };
    let bep44_limits = bencode::Limits {
        max_output_len: 2048,
        ..bep5_limits
    };

    // A maximal BEP 44 mutable put (1000-byte value + 64-byte salt) exceeds 1024B
    // and fits comfortably inside the scoped 2048B BEP 44 budget.
    let keypair = MutableKeypair::from_seed([0x77; 32]);
    let payload_body = "x".repeat(996); // "996:" + 996 bytes = 1000 bytes
    let raw_value = format!("996:{payload_body}");
    assert_eq!(raw_value.len(), MAX_VALUE_BYTES);
    let item = keypair
        .sign(&[b's'; MAX_SALT_BYTES], 1, raw_value.as_bytes())
        .unwrap();
    let put = OwnedQuery::Put {
        value: item.value().to_vec(),
        mutable: Some(OwnedPutMutable {
            key: *item.public_key(),
            sig: *item.signature(),
            seq: item.seq(),
            salt: item.salt().to_vec(),
            cas: Some(0),
        }),
        token: b"tok1".to_vec(),
    };
    assert!(matches!(
        put.encode(b"12345678", NodeId([1; 20]), None, bep5_limits, 8, 100),
        Err(Error::Bencode(err)) if err.kind == bencode::ErrorKind::OutputLimit
    ));
    let encoded = put
        .encode(b"12345678", NodeId([1; 20]), None, bep44_limits, 8, 100)
        .unwrap();
    assert!(encoded.len() > 1024 && encoded.len() <= 2048);

    // BEP 5 responses remain strictly bounded by 1024B.
    let big_values = Node::new(Value::List(vec![bytes(&[0; 6]); 150]));
    assert!(matches!(
        Message::new(
            b"12",
            Body::Response(dict(&[(b"id", bytes(&[1; 20])), (b"values", big_values)])),
            None,
            8,
            200,
        )
        .unwrap()
        .encode(bep5_limits),
        Err(Error::Bencode(err)) if err.kind == bencode::ErrorKind::OutputLimit
    ));
}

#[test]
fn bep46_mutable_magnet_and_payload_roundtrip_and_validation() {
    use spill::protocol::{
        identity::InfoHashV1,
        magnet::{self, Bep46Payload, Magnet, MutableMagnet},
    };

    let pubkey_hex = "77ff84905a91936367c01360803104f92432fcd904a43511876df5cdf3e7e548";
    let pubkey = hex::<32>(pubkey_hex);
    let limits = magnet::Limits::default();

    // Unsalted mutable magnet.
    let unsalted_uri = format!(
        "magnet:?xs=urn:btpk:{pubkey_hex}&dn=Example+Feed&tr=https%3A%2F%2Ftracker.example%2Fannounce&so=0,2-3&x.custom=1"
    );
    let m = MutableMagnet::parse(&unsalted_uri, limits).unwrap();
    assert_eq!(m.public_key(), &pubkey);
    assert!(m.salt().is_empty());
    assert_eq!(m.target(), mutable::mutable_target(&pubkey, b""));
    assert_eq!(m.display_name(), Some(b"Example Feed".as_slice()));
    assert_eq!(
        m.trackers().collect::<Vec<_>>(),
        vec![b"https://tracker.example/announce".as_slice()]
    );
    assert_eq!(m.select_only(), Some(&[0..=0, 2..=3][..]));
    assert_eq!(MutableMagnet::parse(&m.to_uri(), limits).unwrap(), m);

    // Salted mutable magnet (hex "666f6f626172" == "foobar", BEP 44 vector target).
    let salted_uri = format!("magnet:?xs=urn:btpk:{pubkey_hex}&s=666F6f626172");
    let salted = MutableMagnet::parse(&salted_uri, limits).unwrap();
    assert_eq!(salted.salt(), b"foobar");
    assert_eq!(
        salted.target(),
        NodeId(hex::<20>("411eba73b6f087ca51a3795d9c8c938d365e32c1"))
    );
    let reparsed_salted = MutableMagnet::parse(&salted.to_uri(), limits).unwrap();
    assert_eq!(reparsed_salted.public_key(), salted.public_key());
    assert_eq!(reparsed_salted.salt(), salted.salt());
    assert_eq!(reparsed_salted.target(), salted.target());
    assert_eq!(reparsed_salted.to_uri(), salted.to_uri());

    // Empty salt and identical repeated xs/s are accepted.
    let empty_salt =
        MutableMagnet::parse(&format!("magnet:?xs=urn:btpk:{pubkey_hex}&s="), limits).unwrap();
    assert!(empty_salt.salt().is_empty());
    assert!(
        MutableMagnet::parse(
            &format!("magnet:?xs.0=urn:btpk:{pubkey_hex}&xs.1=urn:btpk:{pubkey_hex}&s=aa&s=AA"),
            limits,
        )
        .is_ok()
    );

    // Combined xt + xs=urn:btpk: parses cleanly with BOTH Magnet and MutableMagnet.
    let combined = format!(
        "magnet:?xt=urn:btih:0123456789012345678901234567890123456789&xs=urn:btpk:{pubkey_hex}&s=666f6f626172"
    );
    assert!(Magnet::parse(&combined, limits).is_ok());
    let cm = MutableMagnet::parse(&combined, limits).unwrap();
    assert_eq!(cm.public_key(), &pubkey);
    assert_eq!(cm.salt(), b"foobar");

    // Reject invalid/conflicting pubkeys and salts.
    assert_eq!(
        MutableMagnet::parse("magnet:?dn=no-key", limits).unwrap_err(),
        magnet::Error::MissingPublicKey
    );
    assert_eq!(
        MutableMagnet::parse("magnet:?xs=urn:btpk:abcd", limits).unwrap_err(),
        magnet::Error::InvalidPublicKey
    );
    assert_eq!(
        MutableMagnet::parse(
            &format!(
                "magnet:?xs=urn:btpk:{pubkey_hex}&xs=urn:btpk:{}",
                "11".repeat(32)
            ),
            limits
        )
        .unwrap_err(),
        magnet::Error::ConflictingPublicKeys
    );
    assert_eq!(
        MutableMagnet::parse(&format!("magnet:?xs=urn:btpk:{pubkey_hex}&s=abc"), limits)
            .unwrap_err(),
        magnet::Error::InvalidSalt
    );
    assert_eq!(
        MutableMagnet::parse(
            &format!("magnet:?xs=urn:btpk:{pubkey_hex}&s={}", "aa".repeat(65)),
            limits
        )
        .unwrap_err(),
        magnet::Error::InvalidSalt
    );
    assert_eq!(
        MutableMagnet::parse(
            &format!("magnet:?xs=urn:btpk:{pubkey_hex}&s=aa&s=bb"),
            limits
        )
        .unwrap_err(),
        magnet::Error::ConflictingSalts
    );

    // BEP 46 payload encode/decode round-trip, unknown keys ignored, and resolve_uri.
    let ih = InfoHashV1::from_bytes([0xab; 20]);
    let payload = Bep46Payload {
        info_hash: ih,
        name: Some(b"Release v2".to_vec()),
    };
    let encoded = payload.encode().unwrap();
    assert_eq!(Bep46Payload::decode(&encoded).unwrap(), payload);

    let extra_keys = bencode::encode(
        &dict(&[
            (b"extra", integer(42)),
            (b"ih", bytes(ih.as_bytes())),
            (b"n", bytes(b"Release v2")),
        ]),
        Default::default(),
    )
    .unwrap();
    assert_eq!(Bep46Payload::decode(&extra_keys).unwrap(), payload);

    let resolved = Magnet::parse(&m.resolve_uri(&payload), limits).unwrap();
    assert_eq!(resolved.info_hash().v1(), Some(ih));
    assert_eq!(resolved.display_name(), Some(b"Release v2".as_slice()));
    assert_eq!(
        resolved.trackers().collect::<Vec<_>>(),
        vec![b"https://tracker.example/announce".as_slice()]
    );
    assert_eq!(resolved.select_only(), Some(&[0..=0, 2..=3][..]));

    // Invalid payloads rejected.
    for bad in [
        b"i1e".as_slice(),
        b"de",
        b"d2:ih5:shorte",
        b"d2:ih20:012345678901234567891:ni1ee",
    ] {
        assert_eq!(
            Bep46Payload::decode(bad).unwrap_err(),
            magnet::Error::InvalidPayload
        );
    }
    assert_eq!(
        Bep46Payload {
            info_hash: ih,
            name: Some(vec![b'x'; MAX_VALUE_BYTES]),
        }
        .encode()
        .unwrap_err(),
        magnet::Error::InvalidPayload
    );
}
