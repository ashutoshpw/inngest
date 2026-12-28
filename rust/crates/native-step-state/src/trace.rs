//! Deterministic identifiers used by Go's tracing implementation.

use sha2::Digest;

/// Match Go `tracing.DeterministicSpanConfig` for the first 24 stream bytes.
/// Go hashes a seed, then reads `math/rand/v2`'s ChaCha8 stream, which
/// interleaves four ChaCha blocks by word.
pub fn deterministic_span_config(seed: &[u8]) -> (String, String) {
    let digest = sha2::Sha256::digest(seed);
    let stream = go_chacha8_prefix(&digest);
    (hex(&stream[..16]), hex(&stream[16..24]))
}

/// Return the Go-compatible trace ID for a retained run ULID.
pub fn run_trace_id(run_id: &str) -> Option<String> {
    let run_id = ulid::Ulid::from_string(run_id).ok()?;
    Some(deterministic_span_config(&run_id.to_bytes()).0)
}

fn go_chacha8_prefix(seed: &[u8]) -> [u8; 24] {
    const CONSTANTS: [u32; 4] = [0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574];
    let key = seed
        .chunks_exact(4)
        .map(|word| u32::from_le_bytes(word.try_into().expect("four-byte word")))
        .collect::<Vec<_>>();
    assert_eq!(key.len(), 8, "SHA-256 gives the ChaCha8 key size");

    let mut blocks = [[0u32; 16]; 4];
    for (lane, block) in blocks.iter_mut().enumerate() {
        block[..4].copy_from_slice(&CONSTANTS);
        block[4..12].copy_from_slice(&key);
        block[12] = lane as u32;
        let original_key: [u32; 8] = block[4..12]
            .try_into()
            .expect("ChaCha8 key has eight words");
        for _ in 0..4 {
            quarter_round(block, 0, 4, 8, 12);
            quarter_round(block, 1, 5, 9, 13);
            quarter_round(block, 2, 6, 10, 14);
            quarter_round(block, 3, 7, 11, 15);
            quarter_round(block, 0, 5, 10, 15);
            quarter_round(block, 1, 6, 11, 12);
            quarter_round(block, 2, 7, 8, 13);
            quarter_round(block, 3, 4, 9, 14);
        }
        for index in 0..8 {
            block[index + 4] = block[index + 4].wrapping_add(original_key[index]);
        }
    }

    let mut output = [0u8; 24];
    let mut written = 0;
    'rows: for word in 0..16 {
        for block in &blocks {
            let bytes = block[word].to_le_bytes();
            let remaining = output.len() - written;
            let copied = remaining.min(bytes.len());
            output[written..written + copied].copy_from_slice(&bytes[..copied]);
            written += copied;
            if written == output.len() {
                break 'rows;
            }
        }
    }
    output
}

fn quarter_round(words: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    words[a] = words[a].wrapping_add(words[b]);
    words[d] = (words[d] ^ words[a]).rotate_left(16);
    words[c] = words[c].wrapping_add(words[d]);
    words[b] = (words[b] ^ words[c]).rotate_left(12);
    words[a] = words[a].wrapping_add(words[b]);
    words[d] = (words[d] ^ words[a]).rotate_left(8);
    words[c] = words[c].wrapping_add(words[d]);
    words[b] = (words[b] ^ words[c]).rotate_left(7);
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_span_config_matches_go_tracing_vector() {
        assert_eq!(
            deterministic_span_config(b"whatever"),
            (
                "b9f5a2dd4a1235e85b5d67e2b5f7394b".into(),
                "3ef37e678cd5f60a".into()
            )
        );
        assert_eq!(
            run_trace_id("01ARZ3NDEKTSV4RRFFQ69G5FAV").as_deref(),
            Some("de2e49fed675a885515e09b9185d1f2f")
        );
    }
}
