//! Inactive Go UserError checkpoint DATA. No disposition or service authority.
use crate::{PreparationError, PreparedStep, json};

/// Final step-error facts selected by the response owner. `raw_error` is the
/// Go UserError object, after the actual parser's NoRetry transfer. None/null
/// retains an explicit error:null checkpoint; it is not a function failure.
#[derive(Clone, Copy)]
pub struct ErrorCheckpoint<'a> {
    pub id: &'a str,
    pub raw_error: Option<&'a [u8]>,
    pub negotiated_request_version: i64,
    pub metadata_delta: i64,
}

/// Closed data classification for service admission. This grants no send,
/// reconciliation, outcome conversion or SQL proof authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuationKind {
    OrdinarySuccess,
    ErrorCheckpoint,
    /// Save nothing; enqueue one item per step of a parallel response.
    ParallelPlan,
}

const LIMIT: usize = crate::continuation::MAX_ORDINARY_OUTPUT_BYTES;

// Never retain more than the existing output budget, including Go HTML escaping.
fn append(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), PreparationError> {
    if out.len().checked_add(bytes.len()).is_none_or(|n| n > LIMIT) {
        return Err(PreparationError::ErrStepOutputTooLarge);
    }
    if out.len() + bytes.len() > out.capacity() {
        out.reserve_exact(bytes.len());
    }
    out.extend_from_slice(bytes);
    Ok(())
}
fn raw(out: &mut Vec<u8>, value: &[u8]) -> Result<(), PreparationError> {
    let compact = json::compact_bounded(value, LIMIT - out.len())?;
    if compact.has_ai {
        return Err(PreparationError::Ineligible);
    }
    if compact.oversized {
        return Err(PreparationError::ErrStepOutputTooLarge);
    }
    append(out, &compact.bytes)
}
struct Quoted(Vec<u8>);
impl std::io::Write for Quoted {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.0.len().checked_add(b.len()).is_none_or(|n| n > LIMIT) {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        if self.0.len() + b.len() > self.0.capacity() {
            self.0.reserve_exact(b.len());
        }
        self.0.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn quoted(out: &mut Vec<u8>, s: &str) -> Result<(), PreparationError> {
    let mut q = Quoted(Vec::new());
    serde_json::to_writer(&mut q, s).map_err(|_| PreparationError::ErrStepOutputTooLarge)?;
    raw(out, &q.0)
}

/// Go saveStep payload for a final step error: `{"error":{...}}`.
pub fn prepare_output(id: &str, error: Option<&[u8]>) -> Result<PreparedStep, PreparationError> {
    if id.is_empty() || id.len() > 1024 {
        return Err(PreparationError::Ineligible);
    }
    let b = error.unwrap_or(b"null");
    // The existing HTTP source budget bounds input scanning/allocation. The
    // smaller native output budget is enforced while writing, never afterwards.
    if b.len() > 1024 * 1024 {
        return Err(PreparationError::Ineligible);
    }
    if std::str::from_utf8(b).is_err() {
        return Err(PreparationError::Ineligible);
    }
    let start = json::skip(b, 0);
    let end = json::end(b, start)?;
    if json::skip(b, end) != b.len() {
        return Err(PreparationError::InvalidJson);
    }
    let b = &b[start..end];
    let mut output = Vec::new();
    append(&mut output, b"{\"error\":")?;
    if b == b"null" {
        append(&mut output, b"null}")?;
        return Ok(PreparedStep {
            step_id: id.into(),
            output,
        });
    }
    if b.first() != Some(&b'{') {
        return Err(PreparationError::Ineligible);
    }
    // Decode only typed Go fields. Data/Cause keep their original RawMessage
    // tokens (numbers, duplicate nested keys, surrogates and explicit null).
    let mut fields: [Option<&[u8]>; 6] = [None; 6];
    let mut i = json::skip(b, 1);
    while b.get(i) != Some(&b'}') {
        let k = json::end(b, i)?;
        let key: String =
            serde_json::from_slice(&b[i..k]).map_err(|_| PreparationError::Ineligible)?;
        let index = match key.as_str() {
            "name" => 0,
            "message" => 1,
            "stack" => 2,
            "data" => 3,
            "noRetry" => 4,
            "cause" => 5,
            _ => return Err(PreparationError::Ineligible),
        };
        if fields[index].is_some() {
            return Err(PreparationError::Ineligible);
        }
        i = json::skip(b, json::skip(b, k) + 1);
        let j = json::end(b, i)?;
        fields[index] = Some(&b[i..j]);
        i = json::skip(b, j);
        if b.get(i) == Some(&b',') {
            i = json::skip(b, i + 1);
        } else {
            break;
        }
    }
    let string = |index: usize| -> Result<String, PreparationError> {
        match fields[index] {
            None | Some(b"null") => Ok(String::new()),
            Some(raw) => serde_json::from_slice(raw).map_err(|_| PreparationError::Ineligible),
        }
    };
    append(&mut output, b"{\"name\":")?;
    quoted(&mut output, &string(0)?)?;
    append(&mut output, b",\"message\":")?;
    quoted(&mut output, &string(1)?)?;
    let stack = string(2)?;
    if !stack.is_empty() {
        append(&mut output, b",\"stack\":")?;
        quoted(&mut output, &stack)?;
    }
    if let Some(value) = fields[3] {
        append(&mut output, b",\"data\":")?;
        raw(&mut output, value)?;
    }
    let no_retry = match fields[4] {
        None | Some(b"null") => false,
        Some(v) => serde_json::from_slice::<bool>(v).map_err(|_| PreparationError::Ineligible)?,
    };
    if no_retry {
        append(&mut output, b",\"noRetry\":true")?;
    }
    if let Some(value) = fields[5] {
        append(&mut output, b",\"cause\":")?;
        raw(&mut output, value)?;
    }
    append(&mut output, b"}}")?;
    // Account for the two enclosing objects in the existing Go depth scanner.
    if json::end(&output, 0)? != output.len() {
        return Err(PreparationError::InvalidJson);
    }
    Ok(PreparedStep {
        step_id: id.into(),
        output,
    })
}
