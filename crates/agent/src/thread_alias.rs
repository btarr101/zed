//! Process-local mapping between Zed's persisted thread id and the agent session id.
//!
//! The Agent Thread API addresses threads by persisted `ThreadId`, while the
//! native agent runtime and MCP context injection see the ACP session id. The
//! mapping is intentionally process-local: it is an identity bridge, not agent
//! identity or orchestration state.

use std::{
    collections::HashMap,
    sync::{OnceLock, RwLock},
};

static THREAD_ALIASES: OnceLock<RwLock<HashMap<String, String>>> = OnceLock::new();

fn aliases() -> &'static RwLock<HashMap<String, String>> {
    THREAD_ALIASES.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Records the stable public thread id for an agent session id.
pub fn register_thread_alias(session_id: impl Into<String>, thread_id: impl Into<String>) {
    let Ok(mut aliases) = aliases().write() else {
        return;
    };
    aliases.insert(session_id.into(), thread_id.into());
}

/// Forgets a session alias when a thread is no longer loaded.
pub fn unregister_thread_alias(session_id: &str) {
    if let Ok(mut aliases) = aliases().write() {
        aliases.remove(session_id);
    }
}

/// Returns the stable public thread id for an agent session, if known.
pub fn public_thread_id_for_session(session_id: &str) -> Option<String> {
    aliases().read().ok()?.get(session_id).cloned()
}
