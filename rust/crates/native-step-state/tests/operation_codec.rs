//! Frozen storage/wire contract, independently encoded from the accepted SQL
//! schema. These are storage inputs, not fabricated native effects or proofs.
use native_step_state::operation::*;
use sha2::{Digest, Sha256};

#[test]
fn canonical_storage_bytes_preserve_opaque_tokens_and_reject_other_wire_identities() {
    let bytes = include_bytes!("fixtures/operation-storage-v1.json");
    let hash = &format!("{:x}", Sha256::digest(bytes));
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
    assert_eq!(MAX_RAW_SNAPSHOT_BYTES, 34_603_008);
    assert_eq!(MAX_PRESTATE_BYTES, 77_594_624);
    assert_eq!(MAX_OPERATION_BYTES, 180_355_072);
    assert_eq!(MAX_FIELD_BYTES, 4 * 1024 * 1024);
    let fixture: StorageEnvelopeV1 =
        serde_json::from_slice(include_bytes!("fixtures/operation-storage-v1.json")).unwrap();
    let mut e = fixture.clone();
    // Raw prestate keeps its own ceiling; the serialized outer cap is separate.
    e.prestate = format!("\"{}\"", "x".repeat(MAX_PRESTATE_BYTES - 2));
    assert_eq!(e.prestate.len(), MAX_PRESTATE_BYTES);
    assert!(StoredOperation::new(e.clone()).is_ok());
    e.prestate.insert(1, 'x');
    assert_eq!(
        StoredOperation::new(e.clone()).unwrap_err(),
        OperationError::InvalidEnvelope
    );
    // Non-prestate fields keep the old 4 MiB raw ceiling.
    for field in [
        "expected_owner",
        "predecessor_lineage",
        "mutation",
        "saved_output",
        "prepared_successor",
    ] {
        let mut f = fixture.clone();
        let token = escaped_token(MAX_FIELD_BYTES + 2);
        match field {
            "expected_owner" => f.semantic.expected_owner = Some(token),
            "predecessor_lineage" => f.semantic.predecessor_lineage = token,
            "mutation" => f.semantic.mutation = token,
            "saved_output" => f.semantic.saved_output = Some(token),
            "prepared_successor" => f.semantic.prepared_successor = Some(token),
            _ => unreachable!(),
        }
        assert!(
            matches!(
                StoredOperation::new(f),
                Err(OperationError::InvalidEnvelope)
            ),
            "{field}"
        );
    }
    // A smaller raw token can still overflow the complete outer envelope after
    // escaping; field length alone is not the outer wire cap.
    e.prestate = escaped_token(MAX_PRESTATE_BYTES);
    e.semantic.mutation = escaped_token(MAX_FIELD_BYTES);
    e.semantic.predecessor_lineage = escaped_token(MAX_FIELD_BYTES);
    e.semantic.saved_output = Some(escaped_token(MAX_FIELD_BYTES));
    e.semantic.prepared_successor = Some(escaped_token(MAX_FIELD_BYTES));
    assert_eq!(
        StoredOperation::new(e).unwrap_err(),
        OperationError::InvalidEnvelope
    );
}

fn escaped_token(len: usize) -> String {
    assert!(len >= 2 && len.is_multiple_of(2));
    let mut token = String::with_capacity(len);
    token.push('"');
    for _ in 0..(len - 2) / 2 {
        token.push_str("\\\"");
    }
    token.push('"');
    assert_eq!(token.len(), len);
    assert!(serde_json::from_str::<serde_json::Value>(&token).is_ok());
    token
}
