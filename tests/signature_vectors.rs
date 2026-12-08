//! Cross-language signature vectors.
//!
//! These three expected values are the shared contract between the Rust
//! reference implementation (src/signature.rs) and the npm/python clients
//! (packages/npm/test/signature.test.mjs, packages/python/tests/test_signature.py).
//! The values were produced by running `signature::sign` itself, not hand-written.
//! If any implementation drifts, one of the three suites fails.

use nervature::signature::{sign, verify_signature};

const SECRET: &[u8] = b"shared-vector-secret";

#[test]
fn simple_json_body() {
    let body = br#"{"title":"hello","count":1}"#;
    assert_eq!(
        sign(SECRET, body),
        "sha256=1a7ee7637482254acf1a219fc564033b5824ee012bf857d4d6960fbdd7ea7f46"
    );
    assert!(verify_signature(
        SECRET,
        body,
        "sha256=1a7ee7637482254acf1a219fc564033b5824ee012bf857d4d6960fbdd7ea7f46"
    ));
}

#[test]
fn non_ascii_utf8_body() {
    let body = "olá, 世界 — café".as_bytes();
    assert_eq!(
        sign(SECRET, body),
        "sha256=c1d18fed87c1c08e3c6be675ac6b1bf3c7f329ef0c0ea9f520b804a413bcd1ad"
    );
    assert!(verify_signature(
        SECRET,
        body,
        "sha256=c1d18fed87c1c08e3c6be675ac6b1bf3c7f329ef0c0ea9f520b804a413bcd1ad"
    ));
}

#[test]
fn empty_body() {
    let body: &[u8] = b"";
    assert_eq!(
        sign(SECRET, body),
        "sha256=092d0e58dcde35f9641e53be782cd12d4fdff4e6a515ec9556d66527513a6dfe"
    );
    assert!(verify_signature(
        SECRET,
        body,
        "sha256=092d0e58dcde35f9641e53be782cd12d4fdff4e6a515ec9556d66527513a6dfe"
    ));
}
