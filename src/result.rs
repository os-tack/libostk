//! `IntegrationResult` — the result envelope returned by every internal op.
//!
//! Both the MCP/FCP surface (for ostk agents) and the CLI `call` surface
//! (for external workflow systems) return this shape. Callers branch on
//! `ok` and `status`; the `effects` array records what actually happened
//! so the audit log and downstream consumers can reason about partial
//! progress.
//!
//! Status vocabulary is designed to distinguish silent failures from
//! intentional blockage — see the `fcp-workflow` spec's acceptance criteria
//! ("loud failure on silent-exit-0").

use serde::{Deserialize, Serialize};

/// Status of an operation. Callers branch on this in addition to `ok`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// All expected effects verified.
    Done,
    /// Work claimed; downstream may continue.
    Claimed,
    /// Nothing to do; neutral terminal (callers stop downstream).
    NoWork,
    /// Blockage recorded with a structured reason (agent refused).
    Blocked,
    /// Crash, timeout, or missing output without a reason — the silent-
    /// exit-0 case. NEVER substitute `Done` with empty result.
    Errored,
    /// Operation failed but a retry may succeed.
    Retryable,
    /// Hard failure.
    Failed,
    /// Deliberately skipped because a precondition was false.
    Skipped,
}

/// One recorded effect. `kind` discriminates; payload is open-ended.
///
/// Effects are the audit-shaped record of what an op actually did. They
/// double as the input to compensating actions (where possible) and as
/// the breadcrumb trail for downstream tooling.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Effect {
    pub kind: String,
    pub action: String,
    #[serde(flatten)]
    pub data: serde_json::Map<String, serde_json::Value>,
}

impl Effect {
    pub fn new(kind: impl Into<String>, action: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            action: action.into(),
            data: Default::default(),
        }
    }

    pub fn with(mut self, key: impl Into<String>, value: impl Into<serde_json::Value>) -> Self {
        self.data.insert(key.into(), value.into());
        self
    }
}

/// The envelope every internal op returns.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntegrationResult {
    pub ok: bool,
    pub status: Status,
    #[serde(default)]
    pub result: serde_json::Value,
    #[serde(default)]
    pub effects: Vec<Effect>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub metrics: serde_json::Map<String, serde_json::Value>,
}

impl IntegrationResult {
    /// Successful terminal result with optional `result` payload.
    pub fn done(result: serde_json::Value) -> Self {
        Self {
            ok: true,
            status: Status::Done,
            result,
            effects: Vec::new(),
            error: None,
            metrics: Default::default(),
        }
    }

    /// No work to claim. Callers should stop downstream.
    pub fn no_work() -> Self {
        Self {
            ok: true,
            status: Status::NoWork,
            result: serde_json::Value::Null,
            effects: Vec::new(),
            error: None,
            metrics: Default::default(),
        }
    }

    /// Work successfully claimed; downstream may proceed.
    pub fn claimed(result: serde_json::Value) -> Self {
        Self {
            ok: true,
            status: Status::Claimed,
            result,
            effects: Vec::new(),
            error: None,
            metrics: Default::default(),
        }
    }

    /// Agent refused with a structured reason. `ok=true` because the
    /// blockage was recorded; callers branch on `Status::Blocked`.
    pub fn blocked(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self {
            ok: true,
            status: Status::Blocked,
            result: serde_json::Value::Null,
            effects: Vec::new(),
            error: Some(reason),
            metrics: Default::default(),
        }
    }

    /// Crash, timeout, or missing output. Distinct from `failed` so callers
    /// can tell apart "the runner died" from "the runner reported failure".
    pub fn errored(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self {
            ok: false,
            status: Status::Errored,
            result: serde_json::Value::Null,
            effects: Vec::new(),
            error: Some(reason),
            metrics: Default::default(),
        }
    }

    /// Hard failure (model API error, kernel refused, etc.).
    pub fn failed(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self {
            ok: false,
            status: Status::Failed,
            result: serde_json::Value::Null,
            effects: Vec::new(),
            error: Some(reason),
            metrics: Default::default(),
        }
    }

    /// Operation failed but the caller may retry.
    pub fn retryable(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self {
            ok: false,
            status: Status::Retryable,
            result: serde_json::Value::Null,
            effects: Vec::new(),
            error: Some(reason),
            metrics: Default::default(),
        }
    }

    /// Append an effect (builder-style).
    pub fn effect(mut self, effect: Effect) -> Self {
        self.effects.push(effect);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn done_round_trip() {
        let r = IntegrationResult::done(serde_json::json!({"ideas_id": "x"}))
            .effect(Effect::new("needle", "create").with("id", "→042"));
        let s = serde_json::to_string(&r).unwrap();
        let back: IntegrationResult = serde_json::from_str(&s).unwrap();
        assert!(back.ok);
        assert_eq!(back.status, Status::Done);
        assert_eq!(back.result["ideas_id"], "x");
        assert_eq!(back.effects.len(), 1);
        assert_eq!(back.effects[0].kind, "needle");
        assert_eq!(back.effects[0].data["id"], "→042");
    }

    #[test]
    fn no_work_is_terminal_neutral() {
        let r = IntegrationResult::no_work();
        assert!(r.ok);
        assert_eq!(r.status, Status::NoWork);
        assert!(r.effects.is_empty());
    }

    #[test]
    fn errored_distinguished_from_failed() {
        let e = IntegrationResult::errored("silent exit 0, no output");
        let f = IntegrationResult::failed("model API 500");
        assert!(!e.ok && !f.ok);
        assert_eq!(e.status, Status::Errored);
        assert_eq!(f.status, Status::Failed);
    }

    #[test]
    fn blocked_is_ok_true() {
        // Acceptance: blockage that was recorded successfully is ok=true.
        let r = IntegrationResult::blocked("SYNTH_REFUSED: insufficient context");
        assert!(r.ok);
        assert_eq!(r.status, Status::Blocked);
        assert_eq!(
            r.error.as_deref(),
            Some("SYNTH_REFUSED: insufficient context")
        );
    }

    #[test]
    fn status_serializes_snake_case() {
        let s = serde_json::to_string(&Status::NoWork).unwrap();
        assert_eq!(s, "\"no_work\"");
        let back: Status = serde_json::from_str("\"no_work\"").unwrap();
        assert_eq!(back, Status::NoWork);
    }
}
