//! Frozen storage/wire contract, independently encoded from the accepted SQL
//! schema. These are storage inputs, not fabricated native effects or proofs.
use native_step_state::operation::*;
use sha2::{Digest, Sha256};

#[test]
fn canonical_storage_bytes_preserve_opaque_tokens_and_reject_other_wire_identities() {
    let bytes = include_bytes!("fixtures/operation-storage-v1.json");
    let hash = include_str!("fixtures/operation-storage-v1.sha256").trim();
    assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
    let envelope: StorageEnvelopeV1 = serde_json::from_slice(bytes).unwrap();
    let op = StoredOperation::new(envelope.clone()).unwrap();
    assert_eq!(op.as_bytes(), bytes);
    assert_eq!(op.sha256(), hash);
    let loaded = StoredOperation::from_bytes(bytes, hash).unwrap();
    assert_eq!(
        loaded.envelope().prestate,
        r#" { "absent":null, "empty":"", "n":1.00, "escape":"\u0061" } "#
    );
    assert_eq!(
        loaded.envelope().semantic.saved_output.as_deref(),
        Some(" null ")
    );
    assert_eq!(
        loaded.envelope().semantic.prepared_successor.as_deref(),
        Some("\"\"")
    );
    let mut padded = bytes.to_vec();
    padded.push(b' ');
    let hash = format!("{:x}", Sha256::digest(&padded));
    assert!(StoredOperation::from_bytes(&padded, &hash).is_err());
    let mut unsupported = envelope.clone();
    unsupported.source.authority = SourceAuthority::Adoption {
        manifest_id: "00000000-0000-4000-8000-000000000001".into(),
    };
    assert_eq!(
        StoredOperation::new(unsupported).unwrap_err(),
        OperationError::UnsupportedSource
    );
    for token in [
        "1e9999".to_owned(),
        format!("{}0{}", "[".repeat(129), "]".repeat(129)),
    ] {
        let mut e = envelope.clone();
        e.prestate = token;
        assert!(
            StoredOperation::new(e).is_err(),
            "keep current SQL Value numeric/depth limits"
        );
    }
    let mut changed = envelope;
    changed.source.source_payload.push(' ');
    assert!(StoredOperation::new(changed).is_err());
}

#[test]
fn operation_cap_counts_the_complete_encoded_envelope_including_escaping() {
    let mut e: StorageEnvelopeV1 =
        serde_json::from_slice(include_bytes!("fixtures/operation-storage-v1.json")).unwrap();
    e.prestate = "\"\"".into();
    let overhead = StoredOperation::new(e.clone()).unwrap().as_bytes().len();
    e.prestate = format!("\"{}\"", "x".repeat(MAX_OPERATION_BYTES - overhead));
    assert_eq!(
        StoredOperation::new(e.clone()).unwrap().as_bytes().len(),
        4_194_304
    );
    e.prestate.insert(1, 'x');
    assert!(StoredOperation::new(e.clone()).is_err());
    // A smaller raw token can still overflow after its quotes/backslashes are
    // escaped inside the outer envelope; raw token length is not the cap.
    e.prestate = serde_json::to_string(&"\"".repeat(1_100_000)).unwrap();
    assert!(e.prestate.len() < MAX_OPERATION_BYTES);
    assert!(StoredOperation::new(e).is_err());
}
