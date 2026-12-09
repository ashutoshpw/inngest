//! Bounded DATA from the actual SDK owner, without transport or failure authority.
use super::{MAX_SDK_RESPONSE_BODY_SIZE, PreparedSdkRequest, SdkHttpError};
use reqwest::{Response, Url};
use serde::Serialize;
use std::{error::Error, fmt, io, net::SocketAddr};

const URI_LIMIT: usize = 8192;
const BINDING_LIMIT: usize = 12288;
const HEADER_TOTAL: usize = 2048;
const HEADER_NAMES: [(&str, usize); 7] = [
    ("x-inngest-sdk", 1024),
    ("x-inngest-no-retry", 16),
    ("x-inngest-req-version", 32),
    ("retry-after", 128),
    ("content-length", 32),
    ("content-type", 256),
    ("content-encoding", 64),
];
pub const MAX_SDK_DIAGNOSTICS_JSON_SIZE: usize = 16384;

macro_rules! tags {
    ($name:ident { $($value:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
        pub enum $name { $($value),+ }
    };
}
tags!(LegacySdkCodeV1 {
    InvalidRequest,
    InvalidBudget,
    DeadlineExceeded,
    Cancelled,
    UnsupportedScheme,
    PrivateAddress,
    DnsFailure,
    ClientConfiguration,
    RequestFailed,
    ResponseTooLarge,
    UnsupportedContentEncoding,
    ResponseBodyFailed,
    InvalidStreamResponse
});
impl From<SdkHttpError> for LegacySdkCodeV1 {
    fn from(code: SdkHttpError) -> Self {
        match code {
            SdkHttpError::InvalidRequest => Self::InvalidRequest,
            SdkHttpError::InvalidBudget => Self::InvalidBudget,
            SdkHttpError::DeadlineExceeded => Self::DeadlineExceeded,
            SdkHttpError::Cancelled => Self::Cancelled,
            SdkHttpError::UnsupportedScheme => Self::UnsupportedScheme,
            SdkHttpError::PrivateAddress => Self::PrivateAddress,
            SdkHttpError::DnsFailure => Self::DnsFailure,
            SdkHttpError::ClientConfiguration => Self::ClientConfiguration,
            SdkHttpError::RequestFailed => Self::RequestFailed,
            SdkHttpError::ResponseTooLarge => Self::ResponseTooLarge,
            SdkHttpError::UnsupportedContentEncoding => Self::UnsupportedContentEncoding,
            SdkHttpError::ResponseBodyFailed => Self::ResponseBodyFailed,
            SdkHttpError::InvalidStreamResponse => Self::InvalidStreamResponse,
        }
    }
}
tags!(FailureOrigin {
    EngineErr,
    BodyLimit,
    CancellationReady,
    CallDeadlineElapsed,
    ExistingSdkFailure
});
tags!(ErrorSite {
    SendAwait,
    BodyAwait,
    BodyLimit
});
tags!(LastObserved {
    BeforeHead,
    HeadObserved,
    BodyAwaitEntered,
    BodyComplete
});
tags!(Uninspected {
    UnboundedPublicTraversal,
    NotInspectedV1
});
tags!(ChainTermination {
    End,
    DepthLimit,
    Cycle,
    NoEngine
});
tags!(SourceNodeKind {
    ReqwestRoot,
    KnownStdIo,
    OtherSource
});
tags!(IoKindV1 {
    ConnectionRefused,
    ConnectionReset,
    ConnectionAborted,
    NotConnected,
    AddrInUse,
    AddrNotAvailable,
    BrokenPipe,
    TimedOut,
    UnexpectedEof,
    InvalidData,
    WouldBlock,
    Other,
    Unmapped
});
tags!(Availability {
    ExactPrivate,
    OverLimit,
    Unavailable,
    Limited
});
tags!(MethodV1 { Post });
tags!(Coverage {
    CompleteForThisV1,
    Unavailable,
    UnsupportedTargetBytes,
    UnsupportedBinding,
    UnsupportedHeaderBytes,
    UnsupportedSourceDepth,
    UnsupportedSourceCycle,
    UnsupportedPrefixCapacity,
    UnsupportedCounter
});
tags!(ObservedHttpVersion {
    H09,
    H10,
    H11,
    H2,
    H3,
    Other
});
tags!(HeadStage {
    OuterHttpAfterReqwestProcessing
});
// Usability follows HeaderValue::to_str(), including its ASCII/tab restriction.
// This does not label arbitrary UTF8 bytes as parser-usable.
tags!(HeaderState {
    AbsentAtSdkBoundary,
    Empty,
    PresentUsable,
    PresentUnusable,
    OverLimit
});
tags!(NoRetryInput {
    Missing,
    Empty,
    ExactTrue,
    OtherUsable,
    Unusable,
    OverLimit
});
tags!(VersionParse {
    PresentParsed,
    DefaultedMissing,
    DefaultedInvalid,
    Unsupported
});
tags!(LengthState {
    ParsedHeader,
    MissingAtSdk,
    Invalid,
    OverLimit
});
tags!(LengthSource {
    UntrustedSdkVisibleHeader
});
tags!(ResponseErrLayer {
    NotProducedByThisOwner
});

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct EngineFactsV1 {
    pub builder: bool,
    pub redirect: bool,
    pub status_error: bool,
    pub request: bool,
    pub body: bool,
    pub decode: bool,
    pub upgrade: bool,
    pub status: Option<u16>,
    pub error_url_present: bool,
    pub connect: Uninspected,
    pub timeout: Uninspected,
    pub dns: Uninspected,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct SourceNodeV1 {
    pub kind: SourceNodeKind,
    pub io_kind: Option<IoKindV1>,
    pub raw_os_error: Option<i32>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct SourceChainV1 {
    pub nodes: [Option<SourceNodeV1>; 8],
    pub len: u8,
    pub termination: ChainTermination,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RequestFactsV1 {
    pub method: MethodV1,
    pub prepared_target: Availability,
    pub request_binding: Availability,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct SelectedHeaderV1 {
    pub state: HeaderState,
    pub bytes: u64,
    pub second_value_present: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct DeclaredLengthV1 {
    pub state: LengthState,
    pub value: Option<u64>,
    pub source: LengthSource,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ResponseHeadV1 {
    pub http_status: u16,
    pub observed_http_version: ObservedHttpVersion,
    pub stage: HeadStage,
    pub stream_envelope_finalized: bool,
    pub selected: [SelectedHeaderV1; 7],
    pub sdk_marker: HeaderState,
    pub request_version: Option<i64>,
    pub version_parse: VersionParse,
    pub no_retry_input: NoRetryInput,
    pub outer_head_no_retry: Option<bool>,
    pub retry_at_ms: Option<i64>,
    pub retry_at_computed: bool,
    pub declared_content_length: DeclaredLengthV1,
    pub decoded_length_hint: Option<u64>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct BodyObservationV1 {
    pub accepted_prefix_bytes: u64,
    pub returned_chunk_bytes: Option<u64>,
    pub observed_at_least: u64,
    pub complete: bool,
    pub response_limit: u64,
    pub limit_exceeded: bool,
    pub private_prefix: Availability,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct DiagnosticCoverageV1 {
    pub request: Coverage,
    pub header: Coverage,
    pub source_chain: Coverage,
    pub body_prefix: Coverage,
}
/// No untrusted text, byte strings, addresses, IDs, URI, hashes or engine formatter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SdkFailureDiagnosticsV1 {
    pub v: u8,
    pub legacy_code: LegacySdkCodeV1,
    pub origin: FailureOrigin,
    pub site: Option<ErrorSite>,
    pub last_observed: LastObserved,
    pub engine: Option<EngineFactsV1>,
    pub chain: SourceChainV1,
    pub reported_tls: Uninspected,
    pub reported_protocol: Uninspected,
    pub request: RequestFactsV1,
    pub head: Option<ResponseHeadV1>,
    pub body: BodyObservationV1,
    pub coverage: DiagnosticCoverageV1,
    pub response_err: ResponseErrLayer,
}

/// Fixed-size adjunct over the same retained public source walk as V1.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SdkFailureDiagnosticsV2 {
    pub v: u8,
    pub base: SdkFailureDiagnosticsV1,
    pub hyper_protocol: HyperProtocolInspectionV2,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HyperProtocolInspectionV2 {
    /// Same visited indices as base.chain; None beyond its length is unvisited.
    pub nodes: [Option<HyperProtocolFactsV2>; 8],
    pub matched_nodes: u8,
    pub coverage: HyperProtocolCoverageV2,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct HyperProtocolFactsV2 {
    pub is_parse: bool,
    pub is_parse_status: bool,
    pub is_incomplete_message: bool,
}
tags!(HyperProtocolCoverageV2 {
    NoEngine,
    CompleteForThisV2,
    UnsupportedSourceDepth,
    UnsupportedSourceCycle
});
pub const MAX_SDK_DIAGNOSTICS_V2_JSON_SIZE: usize = 16384;

tags!(SdkDiagnosticsWriteError { UnsupportedDtoSize });
impl SdkFailureDiagnosticsV1 {
    /// Writes without an intermediate JSON allocation; never exceeds the v1 cap.
    /// Caller-provided generic serializers have their own allocation behavior.
    pub fn write_json(&self, output: &mut [u8]) -> Result<usize, SdkDiagnosticsWriteError> {
        write_diagnostics_json(self, output, MAX_SDK_DIAGNOSTICS_JSON_SIZE)
    }
}
impl SdkFailureDiagnosticsV2 {
    /// Fixed DATA only, using the same checked sink and error behavior as V1.
    pub fn write_json(&self, output: &mut [u8]) -> Result<usize, SdkDiagnosticsWriteError> {
        write_diagnostics_json(self, output, MAX_SDK_DIAGNOSTICS_V2_JSON_SIZE)
    }
}
fn write_diagnostics_json<T: Serialize>(
    value: &T,
    output: &mut [u8],
    limit: usize,
) -> Result<usize, SdkDiagnosticsWriteError> {
    struct Sink<'a> {
        bytes: &'a mut [u8],
        used: usize,
    }
    impl io::Write for Sink<'_> {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            let end = self
                .used
                .checked_add(input.len())
                .filter(|end| *end <= self.bytes.len())
                .ok_or_else(|| io::Error::from(io::ErrorKind::WriteZero))?;
            self.bytes[self.used..end].copy_from_slice(input);
            self.used = end;
            Ok(input.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let cap = output.len().min(limit);
    let mut sink = Sink {
        bytes: &mut output[..cap],
        used: 0,
    };
    serde_json::to_writer(&mut sink, value)
        .map_err(|_| SdkDiagnosticsWriteError::UnsupportedDtoSize)?;
    Ok(sink.used)
}

pub(super) enum CaptureMode {
    Legacy,
    Detailed,
}
pub(super) enum InternalFailure {
    Existing(SdkHttpError),
    Stop(SdkHttpError),
    Engine {
        code: SdkHttpError,
        site: ErrorSite,
        root: reqwest::Error,
    },
    BodyLimit,
}
impl From<SdkHttpError> for InternalFailure {
    fn from(code: SdkHttpError) -> Self {
        Self::Existing(code)
    }
}
impl InternalFailure {
    pub(super) fn engine(
        progress: &Option<Box<DetailedProgress>>,
        code: SdkHttpError,
        site: ErrorSite,
        root: reqwest::Error,
    ) -> Self {
        if progress.is_some() {
            Self::Engine { code, site, root }
        } else {
            drop(root);
            Self::Existing(code)
        }
    }
}

/// Owns the original engine error privately. No raw constructor, clone or source escape.
pub struct SdkCallFailure {
    code: SdkHttpError,
    origin: FailureOrigin,
    site: Option<ErrorSite>,
    root: Option<reqwest::Error>,
    progress: Option<Box<DetailedProgress>>,
}
impl SdkCallFailure {
    pub fn legacy_code(&self) -> SdkHttpError {
        self.code
    }
    pub fn into_legacy(self) -> SdkHttpError {
        self.code
    }
    pub(super) fn finish(
        failure: InternalFailure,
        mut progress: Option<Box<DetailedProgress>>,
    ) -> Self {
        let (code, origin, site, root) = match failure {
            InternalFailure::Existing(code) => {
                (code, FailureOrigin::ExistingSdkFailure, None, None)
            }
            InternalFailure::Stop(code) => {
                if let Some(p) = progress.as_deref_mut() {
                    p._prefix = None;
                    p.body.private_prefix = Availability::Unavailable;
                }
                let origin = if code == SdkHttpError::Cancelled {
                    FailureOrigin::CancellationReady
                } else {
                    FailureOrigin::CallDeadlineElapsed
                };
                (code, origin, None, None)
            }
            InternalFailure::Engine { code, site, root } => {
                (code, FailureOrigin::EngineErr, Some(site), Some(root))
            }
            InternalFailure::BodyLimit => (
                SdkHttpError::ResponseTooLarge,
                FailureOrigin::BodyLimit,
                Some(ErrorSite::BodyLimit),
                None,
            ),
        };
        Self {
            code,
            origin,
            site,
            root,
            progress,
        }
    }
    /// Inspects the currently retained root on every call. No cached source assertion.
    pub fn diagnostics(&self) -> SdkFailureDiagnosticsV1 {
        self.snapshot_with_chain(None)
    }
    /// Inspects only actual typed Hyper nodes; categories are not network phases.
    pub fn diagnostics_v2(&self) -> SdkFailureDiagnosticsV2 {
        let mut typed = HyperProtocolInspectionV2 {
            nodes: [None; 8],
            matched_nodes: 0,
            coverage: HyperProtocolCoverageV2::NoEngine,
        };
        let base = self.snapshot_with_chain(Some(&mut typed));
        SdkFailureDiagnosticsV2 {
            v: 2,
            base,
            hyper_protocol: typed,
        }
    }
    fn snapshot_with_chain(
        &self,
        typed: Option<&mut HyperProtocolInspectionV2>,
    ) -> SdkFailureDiagnosticsV1 {
        let mut dto = self
            .progress
            .as_deref()
            .map_or_else(DetailedProgress::empty_snapshot, DetailedProgress::snapshot);
        dto.legacy_code = self.code.into();
        dto.origin = self.origin;
        dto.site = self.site;
        if let Some(root) = self.root.as_ref() {
            dto.engine = Some(EngineFactsV1 {
                builder: root.is_builder(),
                redirect: root.is_redirect(),
                status_error: root.is_status(),
                request: root.is_request(),
                body: root.is_body(),
                decode: root.is_decode(),
                upgrade: root.is_upgrade(),
                status: root.status().map(|status| status.as_u16()),
                error_url_present: root.url().is_some(),
                connect: Uninspected::UnboundedPublicTraversal,
                timeout: Uninspected::UnboundedPublicTraversal,
                dns: Uninspected::UnboundedPublicTraversal,
            });
            dto.chain = inspect_chain(root, typed);
            dto.coverage.source_chain = match dto.chain.termination {
                ChainTermination::End => Coverage::CompleteForThisV1,
                ChainTermination::Cycle => Coverage::UnsupportedSourceCycle,
                ChainTermination::DepthLimit => Coverage::UnsupportedSourceDepth,
                ChainTermination::NoEngine => Coverage::Unavailable,
            };
        }
        dto
    }
}
impl fmt::Debug for SdkCallFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SdkCallFailure({:?}, {:?}, {:?})",
            self.code, self.origin, self.site
        )
    }
}
impl fmt::Display for SdkCallFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}
impl Error for SdkCallFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.code)
    }
}

fn inspect_chain(
    root: &reqwest::Error,
    mut typed: Option<&mut HyperProtocolInspectionV2>,
) -> SourceChainV1 {
    let mut result = SourceChainV1 {
        nodes: [None; 8],
        len: 0,
        termination: ChainTermination::End,
    };
    let mut seen: [Option<&(dyn Error + 'static)>; 8] = [None; 8];
    let mut current: Option<&(dyn Error + 'static)> = Some(root);
    while let Some(node) = current {
        if seen[..usize::from(result.len)]
            .iter()
            .flatten()
            .any(|prior| std::ptr::eq(*prior, node))
        {
            result.termination = ChainTermination::Cycle;
            break;
        }
        if result.len == 8 {
            result.termination = ChainTermination::DepthLimit;
            break;
        }
        let index = usize::from(result.len);
        seen[index] = Some(node);
        let io = node.downcast_ref::<io::Error>();
        result.nodes[index] = Some(SourceNodeV1 {
            kind: if index == 0 {
                SourceNodeKind::ReqwestRoot
            } else if io.is_some() {
                SourceNodeKind::KnownStdIo
            } else {
                SourceNodeKind::OtherSource
            },
            io_kind: io.map(|e| io_kind(e.kind())),
            raw_os_error: io.and_then(io::Error::raw_os_error),
        });
        // V1 passes None and does no additional typed work. V2 shares this
        // very same node/source call, including the original cycle/depth order.
        if let Some(out) = typed.as_deref_mut()
            && let Some(error) = node.downcast_ref::<hyper::Error>()
        {
            out.nodes[index] = Some(HyperProtocolFactsV2 {
                is_parse: error.is_parse(),
                is_parse_status: error.is_parse_status(),
                is_incomplete_message: error.is_incomplete_message(),
            });
            out.matched_nodes += 1;
        }
        result.len += 1;
        current = node.source();
    }
    if let Some(out) = typed {
        out.coverage = match result.termination {
            ChainTermination::End => HyperProtocolCoverageV2::CompleteForThisV2,
            ChainTermination::Cycle => HyperProtocolCoverageV2::UnsupportedSourceCycle,
            ChainTermination::DepthLimit => HyperProtocolCoverageV2::UnsupportedSourceDepth,
            ChainTermination::NoEngine => HyperProtocolCoverageV2::NoEngine,
        };
    }
    result
}
fn io_kind(kind: io::ErrorKind) -> IoKindV1 {
    match kind {
        io::ErrorKind::ConnectionRefused => IoKindV1::ConnectionRefused,
        io::ErrorKind::ConnectionReset => IoKindV1::ConnectionReset,
        io::ErrorKind::ConnectionAborted => IoKindV1::ConnectionAborted,
        io::ErrorKind::NotConnected => IoKindV1::NotConnected,
        io::ErrorKind::AddrInUse => IoKindV1::AddrInUse,
        io::ErrorKind::AddrNotAvailable => IoKindV1::AddrNotAvailable,
        io::ErrorKind::BrokenPipe => IoKindV1::BrokenPipe,
        io::ErrorKind::TimedOut => IoKindV1::TimedOut,
        io::ErrorKind::UnexpectedEof => IoKindV1::UnexpectedEof,
        io::ErrorKind::InvalidData => IoKindV1::InvalidData,
        io::ErrorKind::WouldBlock => IoKindV1::WouldBlock,
        io::ErrorKind::Other => IoKindV1::Other,
        _ => IoKindV1::Unmapped,
    }
}

// These private originals intentionally have no formatter/serializer/accessor.
struct RawPrepared {
    _target: Option<String>,
    _binding: Option<RawBinding>,
    _generation: Option<u64>,
    _version: i64,
    _body_len: usize,
}
struct RawBinding {
    _ids: [Option<String>; 4],
    _step: String,
}
pub(super) struct DetailedProgress {
    last: LastObserved,
    request: RequestFactsV1,
    request_coverage: Coverage,
    head: Option<ResponseHeadV1>,
    head_coverage: Coverage,
    body: BodyObservationV1,
    prefix_coverage: Coverage,
    _prepared: Option<RawPrepared>,
    _headers: [Option<Vec<u8>>; 7],
    _remote: Option<SocketAddr>,
    _prefix: Option<Vec<u8>>,
}
impl DetailedProgress {
    pub(super) fn new() -> Self {
        Self {
            last: LastObserved::BeforeHead,
            request: RequestFactsV1 {
                method: MethodV1::Post,
                prepared_target: Availability::Unavailable,
                request_binding: Availability::Unavailable,
            },
            request_coverage: Coverage::Unavailable,
            head: None,
            head_coverage: Coverage::Unavailable,
            body: BodyObservationV1 {
                accepted_prefix_bytes: 0,
                returned_chunk_bytes: None,
                observed_at_least: 0,
                complete: false,
                response_limit: MAX_SDK_RESPONSE_BODY_SIZE as u64,
                limit_exceeded: false,
                private_prefix: Availability::Unavailable,
            },
            prefix_coverage: Coverage::Unavailable,
            _prepared: None,
            _headers: std::array::from_fn(|_| None),
            _remote: None,
            _prefix: None,
        }
    }
    pub(super) fn prepared(&mut self, url: &Url, request: &PreparedSdkRequest<'_>) {
        let target = url.as_str();
        let ids = [
            Some(request.account_id),
            Some(request.run_id),
            request.request_id,
            request.job_id,
        ];
        let uri_ok = target.len() <= URI_LIMIT;
        let binding_bytes = ids
            .iter()
            .flatten()
            .try_fold(request.edge_step_id.len(), |sum, id| {
                sum.checked_add(id.len())
            });
        let binding_ok = ids.iter().flatten().all(|id| id.len() <= 256)
            && request.edge_step_id.len() <= 1024
            && binding_bytes
                .and_then(|n| n.checked_add(if uri_ok { target.len() } else { 0 }))
                .is_some_and(|n| n <= BINDING_LIMIT);
        self.request.prepared_target = if uri_ok {
            Availability::ExactPrivate
        } else {
            Availability::OverLimit
        };
        self.request.request_binding = if binding_ok {
            Availability::ExactPrivate
        } else {
            Availability::Limited
        };
        self.request_coverage = if !uri_ok {
            Coverage::UnsupportedTargetBytes
        } else if !binding_ok {
            Coverage::UnsupportedBinding
        } else {
            Coverage::CompleteForThisV1
        };
        self._prepared = Some(RawPrepared {
            _target: uri_ok.then(|| target.to_owned()),
            _binding: binding_ok.then(|| RawBinding {
                _ids: ids.map(|id| id.map(str::to_owned)),
                _step: request.edge_step_id.to_owned(),
            }),
            _generation: request.generation_id,
            _version: request.request_version,
            _body_len: request.body.len(),
        });
    }
    pub(super) fn head(&mut self, response: &Response) {
        let headers = response.headers();
        let mut total = 0usize;
        let mut selected = [SelectedHeaderV1 {
            state: HeaderState::AbsentAtSdkBoundary,
            bytes: 0,
            second_value_present: false,
        }; 7];
        for (index, (name, cap)) in HEADER_NAMES.iter().enumerate() {
            let mut values = headers.get_all(*name).iter();
            if let Some(value) = values.next() {
                let bytes = value.as_bytes();
                let fits = bytes.len() <= *cap
                    && total
                        .checked_add(bytes.len())
                        .is_some_and(|sum| sum <= HEADER_TOTAL);
                let state = if !fits {
                    HeaderState::OverLimit
                } else if bytes.is_empty() {
                    HeaderState::Empty
                } else if value.to_str().is_ok() {
                    HeaderState::PresentUsable
                } else {
                    HeaderState::PresentUnusable
                };
                selected[index] = SelectedHeaderV1 {
                    state,
                    bytes: bytes.len() as u64,
                    second_value_present: values.next().is_some(),
                };
                if fits {
                    total += bytes.len();
                    self._headers[index] = Some(bytes.to_vec());
                }
            }
        }
        let usable = |index: usize| {
            if selected[index].state == HeaderState::OverLimit {
                None
            } else {
                headers
                    .get(HEADER_NAMES[index].0)
                    .and_then(|v| v.to_str().ok())
            }
        };
        let sdk = usable(0);
        let no_retry = usable(1);
        let rv = usable(2);
        let version = rv.and_then(|v| v.parse::<i64>().ok());
        let rv_over = selected[2].state == HeaderState::OverLimit;
        let cl_over = selected[4].state == HeaderState::OverLimit;
        let declared = usable(4).and_then(|v| v.parse::<u64>().ok());
        let header_over = selected.iter().any(|v| v.state == HeaderState::OverLimit);
        let no_retry_input = match selected[1].state {
            HeaderState::AbsentAtSdkBoundary => NoRetryInput::Missing,
            HeaderState::Empty => NoRetryInput::Empty,
            HeaderState::OverLimit => NoRetryInput::OverLimit,
            HeaderState::PresentUnusable => NoRetryInput::Unusable,
            HeaderState::PresentUsable if no_retry == Some("true") => NoRetryInput::ExactTrue,
            HeaderState::PresentUsable => NoRetryInput::OtherUsable,
        };
        self.head = Some(ResponseHeadV1 {
            http_status: response.status().as_u16(),
            observed_http_version: match response.version() {
                reqwest::Version::HTTP_09 => ObservedHttpVersion::H09,
                reqwest::Version::HTTP_10 => ObservedHttpVersion::H10,
                reqwest::Version::HTTP_11 => ObservedHttpVersion::H11,
                reqwest::Version::HTTP_2 => ObservedHttpVersion::H2,
                reqwest::Version::HTTP_3 => ObservedHttpVersion::H3,
                _ => ObservedHttpVersion::Other,
            },
            stage: HeadStage::OuterHttpAfterReqwestProcessing,
            stream_envelope_finalized: false,
            sdk_marker: selected[0].state,
            request_version: if rv_over {
                None
            } else {
                Some(version.unwrap_or(0))
            },
            version_parse: if rv_over {
                VersionParse::Unsupported
            } else if version.is_some() {
                VersionParse::PresentParsed
            } else if selected[2].state == HeaderState::AbsentAtSdkBoundary {
                VersionParse::DefaultedMissing
            } else {
                VersionParse::DefaultedInvalid
            },
            no_retry_input,
            outer_head_no_retry: if selected[..2]
                .iter()
                .any(|v| v.state == HeaderState::OverLimit)
            {
                None
            } else {
                Some(!super::should_retry(response.status(), no_retry, sdk))
            },
            retry_at_ms: None,
            retry_at_computed: false,
            declared_content_length: DeclaredLengthV1 {
                source: LengthSource::UntrustedSdkVisibleHeader,
                state: if cl_over {
                    LengthState::OverLimit
                } else if declared.is_some() {
                    LengthState::ParsedHeader
                } else if selected[4].state == HeaderState::AbsentAtSdkBoundary {
                    LengthState::MissingAtSdk
                } else {
                    LengthState::Invalid
                },
                value: declared,
            },
            decoded_length_hint: response.content_length(),
            selected,
        });
        self.head_coverage = if header_over {
            Coverage::UnsupportedHeaderBytes
        } else {
            Coverage::CompleteForThisV1
        };
        self._remote = response.remote_addr();
        self.last = LastObserved::HeadObserved;
    }
    pub(super) fn body_await(&mut self) {
        self.last = LastObserved::BodyAwaitEntered;
    }
    pub(super) fn accepted(&mut self, bytes: usize) {
        self.body.accepted_prefix_bytes = bytes as u64;
        self.body.observed_at_least = bytes as u64;
    }
    pub(super) fn body_limit(&mut self, accepted: usize, chunk: usize) {
        self.body.limit_exceeded = true;
        self.body.returned_chunk_bytes = Some(chunk as u64);
        match (accepted as u64).checked_add(chunk as u64) {
            Some(sum) => self.body.observed_at_least = sum,
            None => self.prefix_coverage = Coverage::UnsupportedCounter,
        }
    }
    pub(super) fn retain_prefix(&mut self, bytes: Vec<u8>) {
        if bytes.len() <= MAX_SDK_RESPONSE_BODY_SIZE && bytes.capacity() <= 2097152 {
            self._prefix = Some(bytes);
            self.body.private_prefix = Availability::ExactPrivate;
            if self.prefix_coverage != Coverage::UnsupportedCounter {
                self.prefix_coverage = Coverage::CompleteForThisV1;
            }
        } else {
            self.body.private_prefix = Availability::OverLimit;
            self.prefix_coverage = Coverage::UnsupportedPrefixCapacity;
        }
    }
    pub(super) fn body_complete(&mut self) {
        self.body.complete = true;
        self.last = LastObserved::BodyComplete;
    }
    fn empty_snapshot() -> SdkFailureDiagnosticsV1 {
        Self::new().snapshot()
    }
    fn snapshot(&self) -> SdkFailureDiagnosticsV1 {
        SdkFailureDiagnosticsV1 {
            v: 1,
            legacy_code: LegacySdkCodeV1::InvalidRequest,
            origin: FailureOrigin::ExistingSdkFailure,
            site: None,
            last_observed: self.last,
            engine: None,
            chain: SourceChainV1 {
                nodes: [None; 8],
                len: 0,
                termination: ChainTermination::NoEngine,
            },
            reported_tls: Uninspected::NotInspectedV1,
            reported_protocol: Uninspected::NotInspectedV1,
            request: self.request,
            head: self.head,
            body: self.body,
            coverage: DiagnosticCoverageV1 {
                request: self.request_coverage,
                header: self.head_coverage,
                source_chain: Coverage::Unavailable,
                body_prefix: self.prefix_coverage,
            },
            response_err: ResponseErrLayer::NotProducedByThisOwner,
        }
    }
}
