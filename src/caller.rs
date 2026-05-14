//! `CallerIdentity` — driver-specific caller identity attached to every
//! kernel `tools/call`.
//!
//! Each integration driver implements this trait to produce a JSON object
//! describing who is calling. The kernel uses it for ACL decisions and
//! audit lineage; the driver does not authorize, only reports.
//!
//! Example shapes:
//!
//! Discord:
//! ```json
//! {
//!   "actor": "discord",
//!   "guild_id": "...",
//!   "channel": "#terminal",
//!   "user": "scott#1234"
//! }
//! ```
//!
//! Workflow (Windmill):
//! ```json
//! {
//!   "actor": "windmill",
//!   "workflow_provider": "windmill",
//!   "workspace": "ostk-agent",
//!   "flow_path": "u/contact/ideas-pipeline",
//!   "job_id": "019e...",
//!   "module_id": "harvest"
//! }
//! ```

/// A driver-specific caller identity that can be serialized into the
/// `arguments.caller` slot of a kernel `tools/call` request.
///
/// Implementations should produce a JSON object (not a primitive or array).
/// The kernel rejects calls whose `caller` is the wrong shape.
pub trait CallerIdentity {
    /// Render this caller as a JSON value to attach to kernel calls.
    fn to_caller_value(&self) -> serde_json::Value;
}

impl CallerIdentity for serde_json::Value {
    fn to_caller_value(&self) -> serde_json::Value {
        self.clone()
    }
}

impl<T: CallerIdentity + ?Sized> CallerIdentity for &T {
    fn to_caller_value(&self) -> serde_json::Value {
        (*self).to_caller_value()
    }
}

impl<T: CallerIdentity + ?Sized> CallerIdentity for Box<T> {
    fn to_caller_value(&self) -> serde_json::Value {
        (**self).to_caller_value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Windmill {
        workspace: String,
        flow: String,
        job_id: String,
    }

    impl CallerIdentity for Windmill {
        fn to_caller_value(&self) -> serde_json::Value {
            serde_json::json!({
                "actor": "windmill",
                "workspace": self.workspace,
                "flow_path": self.flow,
                "job_id": self.job_id,
            })
        }
    }

    #[test]
    fn driver_shape_renders() {
        let c = Windmill {
            workspace: "ostk-agent".into(),
            flow: "u/contact/ideas-pipeline".into(),
            job_id: "019e".into(),
        };
        let v = c.to_caller_value();
        assert_eq!(v["actor"], "windmill");
        assert_eq!(v["workspace"], "ostk-agent");
        assert_eq!(v["job_id"], "019e");
    }

    #[test]
    fn value_passes_through() {
        let v = serde_json::json!({"actor": "test"});
        assert_eq!(v.to_caller_value(), v);
    }
}
