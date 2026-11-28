use spill::protocol::s3::{
    EMPTY_SHA256_HEX, SigningKey, build_request_target, format_amz_date, parse_retry_after,
    sha256_hex_and_base64, sign_v4, uri_encode,
};
use std::time::Duration;
use url::Url;

// Official AWS S3 SigV4 documentation vectors ("Example: GET Object" and "Example: PUT Object").
const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const MAY_24_2013_UTC: u64 = 1_369_353_600;

#[test]
fn aws_sigv4_get_object_golden_vector() {
    assert_eq!(
        format_amz_date(MAY_24_2013_UTC),
        ("20130524".into(), "20130524T000000Z".into())
    );
    let endpoint: Url = "https://s3.amazonaws.com/".parse().unwrap();
    let target = build_request_target(&endpoint, "examplebucket", "test.txt", false, None).unwrap();
    assert_eq!(
        target.url.as_str(),
        "https://examplebucket.s3.amazonaws.com/test.txt"
    );
    assert_eq!(target.host, "examplebucket.s3.amazonaws.com");
    assert_eq!(target.canonical_uri, "/test.txt");
    assert_eq!(target.canonical_query, "");

    let auth = sign_v4(
        "GET",
        &target.canonical_uri,
        &target.canonical_query,
        &[
            ("host", &target.host),
            ("range", "bytes=0-9"),
            ("x-amz-content-sha256", EMPTY_SHA256_HEX),
            ("x-amz-date", "20130524T000000Z"),
        ],
        EMPTY_SHA256_HEX,
        &SigningKey {
            access_key_id: ACCESS_KEY,
            secret_access_key: SECRET_KEY,
            session_token: None,
            region: "us-east-1",
        },
        MAY_24_2013_UTC,
    );
    assert_eq!(
        auth,
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );
}

#[test]
fn aws_sigv4_put_object_golden_vector() {
    let endpoint: Url = "https://s3.amazonaws.com/".parse().unwrap();
    let target =
        build_request_target(&endpoint, "examplebucket", "test$file.text", false, None).unwrap();
    assert_eq!(target.canonical_uri, "/test%24file.text");
    let body = b"Welcome to Amazon S3.";
    let (payload_hex, _) = sha256_hex_and_base64(body);
    assert_eq!(
        payload_hex,
        "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"
    );
    assert_eq!(
        sha256_hex_and_base64(b""),
        (
            EMPTY_SHA256_HEX.to_owned(),
            "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=".to_owned()
        )
    );
    let auth = sign_v4(
        "PUT",
        &target.canonical_uri,
        &target.canonical_query,
        &[
            ("date", "Fri, 24 May 2013 00:00:00 GMT"),
            ("host", &target.host),
            ("x-amz-content-sha256", &payload_hex),
            ("x-amz-date", "20130524T000000Z"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
        ],
        &payload_hex,
        &SigningKey {
            access_key_id: ACCESS_KEY,
            secret_access_key: SECRET_KEY,
            session_token: None,
            region: "us-east-1",
        },
        MAY_24_2013_UTC,
    );
    assert_eq!(
        auth,
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
    );
}

#[test]
fn path_style_ports_and_version_query_encoding() {
    let endpoint: Url = "https://127.0.0.1:4566/".parse().unwrap();
    let target = build_request_target(
        &endpoint,
        "my-bucket",
        "prefix/pieces/v1/abc/0",
        true,
        Some("v/1+2=3"),
    )
    .unwrap();
    assert_eq!(target.host, "127.0.0.1:4566");
    assert_eq!(target.canonical_uri, "/my-bucket/prefix/pieces/v1/abc/0");
    assert_eq!(target.canonical_query, "versionId=v%2F1%2B2%3D3");
    assert_eq!(
        target.url.as_str(),
        "https://127.0.0.1:4566/my-bucket/prefix/pieces/v1/abc/0?versionId=v%2F1%2B2%3D3"
    );
    assert_eq!(uri_encode("a b/c~d", false), "a%20b/c~d");
    assert_eq!(uri_encode("a b/c~d", true), "a%20b%2Fc~d");
    // Virtual-hosted addressing rejects IP endpoints.
    assert!(build_request_target(&endpoint, "my-bucket", "k", false, None).is_err());
}

#[test]
fn retry_after_parses_seconds_and_imf_fixdate() {
    assert_eq!(
        parse_retry_after(" 12 ", 1000),
        Some(Duration::from_secs(12))
    );
    assert_eq!(
        parse_retry_after("Fri, 24 May 2013 00:00:30 GMT", MAY_24_2013_UTC),
        Some(Duration::from_secs(30))
    );
    assert_eq!(
        parse_retry_after("Fri, 24 May 2013 00:00:00 GMT", MAY_24_2013_UTC + 10),
        Some(Duration::ZERO)
    );
    assert_eq!(parse_retry_after("not-a-date", MAY_24_2013_UTC), None);
}
