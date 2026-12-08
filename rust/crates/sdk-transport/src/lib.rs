//! Bounded source-oriented SDK HTTP transport. Inactive until reviewed worker integration.
//! No queue, state endpoint, opcode response owner, or service activation is provided.

pub mod invoke;
pub mod retry;
pub mod sdk_http;
pub mod sdk_request;
pub mod sdk_response;
pub mod sleep;
pub mod wait_for_event;
