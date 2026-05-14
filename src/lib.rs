//! libostk — userspace client library for the ostk kernel.
//!
//! Same shape as `libfuse` / `libsystemd` / `libudev`: a Rust library that
//! speaks the protocol of a kernel-like central process so userspace
//! integration daemons don't have to reimplement it.
//!
//! Integration daemons (fcp-discord, fcp-workflow, future
//! ostk-slack/github/jira) bridge an external system to the ostk kernel.
//! They are not document drivers (fcp-midi, fcp-drawio) — there is no
//! in-memory document, no undo, no event log. The source of truth is the
//! kernel `audit.jsonl` plus the external system's own state.
//!
//! This crate provides the runtime pieces every integration driver needs:
//!
//! - [`KernelClient`] / [`KernelConnection`] — JSON-RPC over `.ostk/ostk.sock`
//!   with the full MCP handshake. `verb(verb, args, caller)` injects caller
//!   identity into `arguments.caller`.
//! - [`audit_tail`] — cursor-based tail of `.ostk/audit.jsonl` with
//!   inode-based rotation detection.
//! - [`envelope`] — parser for kernel voice envelope lines
//!   (`[keyword] k:v ...`). Presentation-only — must not produce events.
//! - [`CallerIdentity`] — trait each driver implements to attach
//!   driver-specific identity (Discord channel/author, Windmill job/module).
//! - [`IntegrationResult`] — `{ok, status, result, effects, error, metrics}`
//!   envelope returned by every internal op.

pub mod audit_tail;
pub mod caller;
pub mod envelope;
pub mod kernel;
pub mod result;

pub use audit_tail::{run as run_audit_tail, AuditEvent};
pub use caller::CallerIdentity;
pub use envelope::{split_body, EnvelopeLine};
pub use kernel::{KernelClient, KernelConnection};
pub use result::{Effect, IntegrationResult, Status};
