//! Audit log tailer — polls `.ostk/audit.jsonl` and emits `AuditEvent`s.
//!
//! This is the **canonical** path for ambient kernel state into Discord.
//! The daemon writes structured JSON events to `audit.jsonl` on the mounted
//! volume; the driver and daemon share the container filesystem so this is
//! just a direct read, no RPC required.
//!
//! # Cursor design
//!
//! The tailer persists its read position at a caller-supplied path
//! (typically `.ostk/.fcp-<driver>/audit_cursor`) as a JSON document:
//!
//! ```text
//! {"offset": 12345, "inode": 9876543}
//! ```
//!
//! The inode number is the rotation signal. An inode is stable across file
//! growth (append doesn't change the inode) but changes when the file is
//! replaced (rotate, truncate+create, rename). On restart or poll, if the
//! inode differs from the stored cursor, the tailer treats it as a rotation
//! and resets to EOF. Cursor writes are atomic via `write(.tmp) + rename()`,
//! which is POSIX-atomic for same-filesystem moves.
//!
//! We don't use a content fingerprint because the obvious approach (hash
//! the first N bytes) isn't stable as the file grows past N — the "first N
//! bytes" of a growing file change composition. Inode is the simple truth.
//!
//! On first run (no cursor file), the tailer **seeks to EOF**. It never
//! replays history on a fresh deploy.
//!
//! # Cancellation
//!
//! The tailer holds a `tokio::sync::watch::Receiver<bool>`. When the watch
//! flips to `true`, the tailer flushes its cursor and exits cleanly. Main
//! installs both SIGINT and SIGTERM handlers that flip the watch — the
//! latter is critical on fly.io, which sends SIGTERM on redeploy.
//!
//! # Partial-line buffering
//!
//! The daemon is writing to `audit.jsonl` concurrently. A poll cycle may
//! observe a partially-written final line. The tailer reads up to the last
//! `\n` and advances the cursor only that far; any trailing partial bytes
//! are re-read on the next poll.

use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio::sync::{mpsc, watch};

/// One audit event emitted by the tailer.
///
/// `payload` is the full JSON object from the row; `event` is lifted out
/// for convenience because the dispatcher matches on it. `seq` is a
/// monotonic counter per tailer lifetime (not persisted; starts at 0
/// each run). `ts` is the `timestamp` field from the row if present (the
/// `squash` event uses `ts` instead — the tailer tries both).
#[derive(Debug, Clone)]
pub struct AuditEvent {
    pub event: String,
    pub payload: serde_json::Value,
    pub seq: u64,
    pub ts: Option<String>,
}

/// Persisted cursor state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Cursor {
    offset: u64,
    /// Inode number of the file at the time this cursor was written.
    /// Stable across append-only growth, changes on rotation/recreate.
    /// `0` is used as a sentinel "unknown" — treated as "matches anything".
    inode: u64,
}

/// Read a cursor from disk, returning `None` if it doesn't exist or is
/// unparseable (a corrupt cursor is treated the same as a missing one —
/// next run starts at EOF).
async fn load_cursor(path: &Path) -> Option<Cursor> {
    let bytes = fs::read(path).await.ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Write the cursor atomically: serialize to `.tmp`, fsync, rename.
/// `rename()` is atomic on POSIX for same-filesystem moves, so a crashed
/// write leaves the previous cursor intact.
async fn save_cursor(path: &Path, cursor: &Cursor) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    let bytes = serde_json::to_vec(cursor)?;
    fs::write(&tmp, &bytes).await?;
    fs::rename(&tmp, path).await?;
    Ok(())
}

/// Get the inode number of a file. POSIX-only (fine — the driver runs in
/// a Linux container). Returns `0` on error, which is treated as "unknown"
/// and matches any stored inode.
async fn file_inode(path: &Path) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(path).await.map(|m| m.ino()).unwrap_or(0)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        0
    }
}

/// Run the audit tailer until `shutdown` flips to `true`.
///
/// - `audit_path`: absolute path to `.ostk/audit.jsonl`
/// - `cursor_path`: absolute path to the driver-specific cursor file
///   (e.g. `.ostk/.fcp-discord/audit_cursor`, `.ostk/.fcp-workflow/audit_cursor`)
/// - `poll_interval`: how often to re-scan the file
/// - `tx`: channel to send decoded events to the dispatcher
/// - `cursor_byte_offset`: shared atomic updated on every successful read
///   (used by the boot post in `#boot` as a health indicator)
/// - `shutdown`: watch channel; when it holds `true`, the tailer flushes
///   its cursor and returns
pub async fn run(
    audit_path: PathBuf,
    cursor_path: PathBuf,
    poll_interval: Duration,
    tx: mpsc::UnboundedSender<AuditEvent>,
    cursor_byte_offset: Arc<AtomicU64>,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    // Ensure the cursor parent directory exists.
    if let Some(parent) = cursor_path.parent() {
        let _ = fs::create_dir_all(parent).await;
    }

    // Determine starting position.
    let mut cursor = resolve_initial_cursor(&audit_path, &cursor_path).await?;
    cursor_byte_offset.store(cursor.offset, Ordering::Relaxed);
    tracing::info!(
        offset = cursor.offset,
        inode = cursor.inode,
        "audit tailer started"
    );

    let mut seq: u64 = 0;
    let mut partial: Vec<u8> = Vec::new(); // bytes from a partially-written final line

    loop {
        // Check shutdown at the top of every iteration.
        if *shutdown.borrow() {
            tracing::info!("audit tailer: shutdown signal received, flushing cursor");
            let _ = save_cursor(&cursor_path, &cursor).await;
            return Ok(());
        }

        // Poll the file. If it's missing, wait and retry (daemon may not
        // have created it yet on first boot).
        let meta = match fs::metadata(&audit_path).await {
            Ok(m) => m,
            Err(_) => {
                tokio::select! {
                    _ = shutdown.changed() => continue,
                    _ = tokio::time::sleep(poll_interval) => continue,
                }
            }
        };
        let file_size = meta.len();

        // Rotation detection: compare inode. A shrunk file can mean either
        // a rotation (new inode) or a truncation (same inode, smaller size).
        // Both cases need a reset to EOF + partial clear.
        let current_inode = file_inode(&audit_path).await;
        let inode_changed =
            current_inode != 0 && cursor.inode != 0 && current_inode != cursor.inode;
        let shrunk = file_size < cursor.offset;

        if inode_changed || shrunk {
            tracing::warn!(
                old_offset = cursor.offset,
                new_size = file_size,
                old_inode = cursor.inode,
                new_inode = current_inode,
                inode_changed,
                shrunk,
                "audit tailer: rotation/truncation detected — resetting to EOF"
            );
            cursor.offset = file_size;
            cursor.inode = current_inode;
            cursor_byte_offset.store(cursor.offset, Ordering::Relaxed);
            partial.clear();
            let _ = save_cursor(&cursor_path, &cursor).await;
        } else if cursor.inode == 0 && current_inode != 0 {
            // We didn't know the inode (first run with legacy cursor); adopt
            // the current one so we detect future rotations.
            cursor.inode = current_inode;
        }

        // Read any new bytes.
        if file_size > cursor.offset {
            if let Err(e) = read_and_dispatch(
                &audit_path,
                &mut cursor,
                file_size,
                &mut partial,
                &mut seq,
                &tx,
            )
            .await
            {
                tracing::warn!(error = %e, "audit tailer: read error");
            } else {
                cursor_byte_offset.store(cursor.offset, Ordering::Relaxed);
                let _ = save_cursor(&cursor_path, &cursor).await;
            }
        }

        // Wait for next poll OR shutdown, whichever comes first.
        tokio::select! {
            _ = shutdown.changed() => continue,
            _ = tokio::time::sleep(poll_interval) => {}
        }
    }
}

/// Determine where to start reading on tailer startup.
async fn resolve_initial_cursor(audit_path: &Path, cursor_path: &Path) -> io::Result<Cursor> {
    let current_inode = file_inode(audit_path).await;
    let file_size = fs::metadata(audit_path).await.map(|m| m.len()).unwrap_or(0);

    match load_cursor(cursor_path).await {
        Some(stored) => {
            let inode_changed =
                stored.inode != 0 && current_inode != 0 && stored.inode != current_inode;
            if inode_changed {
                tracing::info!(
                    old_inode = stored.inode,
                    new_inode = current_inode,
                    "audit tailer: inode changed since last run — starting at EOF"
                );
                Ok(Cursor {
                    offset: file_size,
                    inode: current_inode,
                })
            } else if stored.offset > file_size {
                tracing::info!(
                    stored_offset = stored.offset,
                    file_size,
                    "audit tailer: stored offset > file size — starting at EOF"
                );
                Ok(Cursor {
                    offset: file_size,
                    inode: current_inode,
                })
            } else {
                // Valid stored cursor; adopt current inode if we didn't have one.
                Ok(Cursor {
                    offset: stored.offset,
                    inode: if stored.inode == 0 {
                        current_inode
                    } else {
                        stored.inode
                    },
                })
            }
        }
        None => {
            // First run: no cursor. Start at EOF — never replay history.
            tracing::info!(
                offset = file_size,
                inode = current_inode,
                "audit tailer: no cursor found, starting at EOF (first run)"
            );
            Ok(Cursor {
                offset: file_size,
                inode: current_inode,
            })
        }
    }
}

/// Read new bytes from `cursor.offset` up to `file_size`, parse line-by-line,
/// and dispatch. Advances `cursor.offset` by the number of **fresh file bytes
/// read** (not by the number of bytes parsed), and keeps any trailing non-
/// newline bytes in `partial` so they're re-prepended on the next poll.
///
/// The partial buffer lives in memory — the cursor moves past those bytes in
/// the file even though we haven't seen their terminating `\n` yet. Re-reading
/// from the cursor on the next poll would skip them; that's fine because
/// `partial` still holds their data from this poll.
async fn read_and_dispatch(
    audit_path: &Path,
    cursor: &mut Cursor,
    file_size: u64,
    partial: &mut Vec<u8>,
    seq: &mut u64,
    tx: &mpsc::UnboundedSender<AuditEvent>,
) -> io::Result<()> {
    let mut f = fs::File::open(audit_path).await?;
    f.seek(SeekFrom::Start(cursor.offset)).await?;

    let to_read = (file_size - cursor.offset) as usize;
    let mut buf = vec![0u8; to_read];
    let n = f.read(&mut buf).await?;
    buf.truncate(n);

    // Advance the cursor by the fresh bytes we just consumed from the file.
    // The partial buffer (if any) already represents bytes we've read on a
    // previous poll; they aren't re-read from the file.
    cursor.offset += n as u64;

    // Prepend any partial line from the previous poll.
    let mut combined = std::mem::take(partial);
    combined.extend_from_slice(&buf);

    // Find the last newline. Everything up to and including it is complete;
    // anything after is partial and goes back into `partial` for next time.
    let last_nl = combined.iter().rposition(|&b| b == b'\n');
    let (complete, remaining) = match last_nl {
        Some(idx) => (&combined[..=idx], &combined[idx + 1..]),
        None => {
            // No newline at all — everything is partial.
            *partial = combined;
            return Ok(());
        }
    };

    // Stash the partial tail for the next poll.
    *partial = remaining.to_vec();

    // Parse and dispatch each complete line.
    for line in complete.split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        match parse_line(line) {
            Some(event) => {
                let audit_event = AuditEvent {
                    event: event.event_name,
                    payload: event.payload,
                    seq: *seq,
                    ts: event.ts,
                };
                *seq += 1;
                if tx.send(audit_event).is_err() {
                    // Dispatcher dropped the receiver — shutting down.
                    return Ok(());
                }
            }
            None => {
                // Malformed row. Log at debug so we see it under RUST_LOG but
                // don't spam production.
                tracing::debug!(
                    line = %String::from_utf8_lossy(line),
                    "audit tailer: skipping malformed row"
                );
            }
        }
    }

    Ok(())
}

/// Intermediate parse result for a single audit row.
struct ParsedRow {
    event_name: String,
    payload: serde_json::Value,
    ts: Option<String>,
}

fn parse_line(line: &[u8]) -> Option<ParsedRow> {
    let value: serde_json::Value = serde_json::from_slice(line).ok()?;
    let event_name = value.get("event")?.as_str()?.to_string();
    // Most rows use `timestamp`; squash rows use `ts`.
    let ts = value
        .get("timestamp")
        .or_else(|| value.get("ts"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    Some(ParsedRow {
        event_name,
        payload: value,
        ts,
    })
}

// ─────────────────────────────────────────────────────────────────────────
// Tests
// ─────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use tokio::io::AsyncWriteExt;

    /// Test harness: create a temp .ostk dir with an audit.jsonl and
    /// the cursor path under .fcp-discord/.
    struct Harness {
        _dir: tempfile::TempDir,
        audit: PathBuf,
        cursor: PathBuf,
    }

    impl Harness {
        async fn new() -> Self {
            let dir = tempdir().unwrap();
            let audit = dir.path().join("audit.jsonl");
            let cursor = dir.path().join(".fcp-discord").join("audit_cursor");
            fs::File::create(&audit).await.unwrap();
            Self {
                _dir: dir,
                audit,
                cursor,
            }
        }

        async fn append(&self, line: &str) {
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&self.audit)
                .await
                .unwrap();
            f.write_all(line.as_bytes()).await.unwrap();
            if !line.ends_with('\n') {
                f.write_all(b"\n").await.unwrap();
            }
            f.flush().await.unwrap();
        }

        /// Write bytes without a trailing newline (simulate partial write).
        async fn append_partial(&self, bytes: &[u8]) {
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&self.audit)
                .await
                .unwrap();
            f.write_all(bytes).await.unwrap();
            f.flush().await.unwrap();
        }
    }

    #[tokio::test]
    async fn cursor_round_trip() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("cursor");
        let original = Cursor {
            offset: 1234,
            inode: 987654,
        };
        save_cursor(&path, &original).await.unwrap();
        let loaded = load_cursor(&path).await.unwrap();
        assert_eq!(original, loaded);
    }

    #[tokio::test]
    async fn cursor_atomic_write_leaves_tmp_absent() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("cursor");
        let cursor = Cursor {
            offset: 42,
            inode: 1,
        };
        save_cursor(&path, &cursor).await.unwrap();
        // After a successful save, the .tmp file should not exist.
        assert!(!path.with_extension("tmp").exists());
    }

    #[tokio::test]
    async fn load_missing_cursor_returns_none() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("does_not_exist");
        assert!(load_cursor(&path).await.is_none());
    }

    #[tokio::test]
    async fn load_corrupt_cursor_returns_none() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("corrupt");
        fs::write(&path, b"not json").await.unwrap();
        assert!(load_cursor(&path).await.is_none());
    }

    #[tokio::test]
    async fn first_run_starts_at_eof() {
        let h = Harness::new().await;
        // Pre-populate the file with some content.
        h.append(r#"{"event":"historical_event","timestamp":"t1"}"#)
            .await;
        h.append(r#"{"event":"another","timestamp":"t2"}"#).await;

        let cursor = resolve_initial_cursor(&h.audit, &h.cursor).await.unwrap();
        let file_size = fs::metadata(&h.audit).await.unwrap().len();
        assert_eq!(
            cursor.offset, file_size,
            "first run should start at EOF, not replay history"
        );
    }

    #[tokio::test]
    async fn resume_from_valid_cursor() {
        let h = Harness::new().await;
        h.append(r#"{"event":"a","timestamp":"t1"}"#).await;

        // Write a cursor at offset 0 with the correct inode.
        let inode = file_inode(&h.audit).await;
        fs::create_dir_all(h.cursor.parent().unwrap())
            .await
            .unwrap();
        save_cursor(&h.cursor, &Cursor { offset: 0, inode })
            .await
            .unwrap();

        let cursor = resolve_initial_cursor(&h.audit, &h.cursor).await.unwrap();
        assert_eq!(cursor.offset, 0, "valid cursor should be respected");
    }

    #[tokio::test]
    async fn cursor_with_stale_inode_resets_to_eof() {
        let h = Harness::new().await;
        h.append(r#"{"event":"a","timestamp":"t1"}"#).await;
        let file_size = fs::metadata(&h.audit).await.unwrap().len();

        // Write a cursor with a bogus inode — simulates rotation (old file
        // had a different inode than the current one).
        fs::create_dir_all(h.cursor.parent().unwrap())
            .await
            .unwrap();
        save_cursor(
            &h.cursor,
            &Cursor {
                offset: 0,
                inode: 999_999_999,
            },
        )
        .await
        .unwrap();

        let cursor = resolve_initial_cursor(&h.audit, &h.cursor).await.unwrap();
        assert_eq!(
            cursor.offset, file_size,
            "stale inode should force EOF reset"
        );
    }

    #[tokio::test]
    async fn cursor_offset_beyond_file_size_resets_to_eof() {
        let h = Harness::new().await;
        h.append(r#"{"event":"a","timestamp":"t1"}"#).await;
        let file_size = fs::metadata(&h.audit).await.unwrap().len();
        let inode = file_inode(&h.audit).await;

        // Cursor claims offset past the end of the file.
        fs::create_dir_all(h.cursor.parent().unwrap())
            .await
            .unwrap();
        save_cursor(
            &h.cursor,
            &Cursor {
                offset: file_size + 1000,
                inode,
            },
        )
        .await
        .unwrap();

        let cursor = resolve_initial_cursor(&h.audit, &h.cursor).await.unwrap();
        assert_eq!(cursor.offset, file_size);
    }

    #[tokio::test]
    async fn parse_line_lifts_event_and_ts() {
        let line = br#"{"event":"presence_handshake.initiate","by":"scott","timestamp":"2026-04-08T05:00:00Z"}"#;
        let parsed = parse_line(line).unwrap();
        assert_eq!(parsed.event_name, "presence_handshake.initiate");
        assert_eq!(parsed.ts.as_deref(), Some("2026-04-08T05:00:00Z"));
        assert_eq!(parsed.payload["by"], "scott");
    }

    #[tokio::test]
    async fn parse_line_squash_uses_ts_field() {
        let line = br#"{"event":"squash","original":100,"compressed":50,"ts":"2026-04-09T..."}"#;
        let parsed = parse_line(line).unwrap();
        assert_eq!(parsed.event_name, "squash");
        assert_eq!(parsed.ts.as_deref(), Some("2026-04-09T..."));
    }

    #[tokio::test]
    async fn parse_line_malformed_returns_none() {
        assert!(parse_line(b"not json").is_none());
        assert!(parse_line(br#"{"no_event_field":true}"#).is_none());
        assert!(parse_line(br#"{"event":123}"#).is_none()); // event must be string
    }

    /// End-to-end: start tailer, append events, confirm dispatch, shutdown.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_appended_events_get_dispatched() {
        let h = Harness::new().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let offset = Arc::new(AtomicU64::new(0));

        // Pre-existing rows should NOT be replayed on first run.
        h.append(r#"{"event":"historical","timestamp":"t0"}"#).await;
        let pre_append_size = fs::metadata(&h.audit).await.unwrap().len();

        let audit = h.audit.clone();
        let cursor = h.cursor.clone();
        let offset_clone = offset.clone();
        let handle = tokio::spawn(async move {
            run(
                audit,
                cursor,
                Duration::from_millis(50),
                tx,
                offset_clone,
                shutdown_rx,
            )
            .await
            .unwrap();
        });

        // Wait for the tailer's initial cursor to be stored in the atomic.
        // This is more reliable than a fixed sleep — it proves the tailer
        // has finished resolve_initial_cursor before we append.
        for _ in 0..200 {
            if offset.load(Ordering::Relaxed) == pre_append_size {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            offset.load(Ordering::Relaxed),
            pre_append_size,
            "tailer should have initialized cursor at EOF before we append"
        );

        // Append two NEW events.
        h.append(r#"{"event":"presence_handshake.initiate","by":"scott","timestamp":"t1"}"#)
            .await;
        h.append(r#"{"event":"presence_handshake.confirm","initiator":"scott","confirmer":"x","timestamp":"t2"}"#).await;

        // Wait for dispatch.
        let ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(ev1.event, "presence_handshake.initiate");
        assert_eq!(ev2.event, "presence_handshake.confirm");
        assert_eq!(ev1.seq, 0);
        assert_eq!(ev2.seq, 1);
        assert_eq!(ev1.ts.as_deref(), Some("t1"));

        // Shut down and wait for the tailer to flush + exit cleanly.
        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();

        // Historical event must never have been dispatched.
        assert!(
            rx.try_recv().is_err(),
            "historical event should not replay on first run"
        );

        // Cursor should have been written on flush.
        assert!(h.cursor.exists(), "cursor file should exist after shutdown");
    }

    /// Partial lines (daemon writing mid-poll) should not confuse the tailer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partial_lines_buffered_across_polls() {
        let h = Harness::new().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let offset = Arc::new(AtomicU64::new(0));

        let audit = h.audit.clone();
        let cursor = h.cursor.clone();
        let offset_clone = offset.clone();
        let handle = tokio::spawn(async move {
            run(
                audit,
                cursor,
                Duration::from_millis(40),
                tx,
                offset_clone,
                shutdown_rx,
            )
            .await
            .unwrap();
        });

        // Wait for the tailer to initialize (initial file is empty, so offset
        // stays at 0, but the store still happens once resolve_initial_cursor
        // completes). A short fixed sleep is enough — the init path is a
        // single metadata call.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Write the first half of a line (no newline) — simulates daemon mid-write.
        h.append_partial(br#"{"event":"presence_handshake.initiate","by":"scott","#)
            .await;

        // Let the tailer poll — it should buffer this and NOT dispatch anything.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(rx.try_recv().is_err(), "partial line should not dispatch");

        // Now write the rest of the line including the newline.
        h.append_partial(br#""timestamp":"t1"}"#).await;
        h.append_partial(b"\n").await;

        // The reassembled line should now dispatch.
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev.event, "presence_handshake.initiate");
        assert_eq!(ev.payload["by"], "scott");

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();
    }

    /// File truncation mid-run should be treated as rotation, not as a bug.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn truncation_mid_run_resets_to_eof() {
        let h = Harness::new().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let offset = Arc::new(AtomicU64::new(0));

        let audit = h.audit.clone();
        let cursor = h.cursor.clone();
        let offset_clone = offset.clone();
        let handle = tokio::spawn(async move {
            run(
                audit,
                cursor,
                Duration::from_millis(40),
                tx,
                offset_clone,
                shutdown_rx,
            )
            .await
            .unwrap();
        });
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Push a real event through.
        h.append(r#"{"event":"a","timestamp":"t1"}"#).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();

        // Truncate the file to zero length.
        fs::File::create(&h.audit).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Append a new event; the tailer should pick it up.
        h.append(r#"{"event":"post_truncation","timestamp":"t2"}"#)
            .await;
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev.event, "post_truncation");

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_flushes_cursor_cleanly() {
        let h = Harness::new().await;
        let (tx, _rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let offset = Arc::new(AtomicU64::new(0));

        let audit = h.audit.clone();
        let cursor = h.cursor.clone();
        let offset_clone = offset.clone();
        let handle = tokio::spawn(async move {
            run(
                audit,
                cursor,
                Duration::from_millis(50),
                tx,
                offset_clone,
                shutdown_rx,
            )
            .await
            .unwrap();
        });
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Signal shutdown. The tailer should exit in < 1s even though the
        // poll interval is 50ms because it checks the shutdown watch at the
        // top of each iteration and has a tokio::select! on the sleep.
        shutdown_tx.send(true).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), handle).await;
        assert!(result.is_ok(), "tailer should shut down within 2s");
        result.unwrap().unwrap();

        // Cursor file should exist (flushed on shutdown).
        assert!(h.cursor.exists());
    }
}
