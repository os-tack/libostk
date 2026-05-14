// PR-A callers were removed when the verb response path switched to a
// pure terminal-feel code block (no envelope fanning). This module stays
// because its audit-event rendering callers land in PR-B; until then the
// public API is reachable only from tests, so silence dead_code warnings
// at the module level rather than decorating each private helper.
#![allow(dead_code)]

//! Kernel voice envelope parser — PRESENTATION-ONLY.
//!
//! Parses single-line envelope grammar from kernel verb output:
//!
//! ```text
//! [keyword] key1:value1 key2:value2 ...
//! ```
//!
//! This matches haystack's `src/kernel/envelope.rs` strict grammar:
//!
//! ```text
//! ^\[([a-z][a-z0-9_]*)\](?:\s+((?:[a-z][a-z0-9_]*:[^\s]+\s*)+))?$
//! ```
//!
//! # Purpose
//!
//! Splits kernel verb output into `(body, envelopes)` so consumers can
//! render the non-envelope lines as primary output and the envelope
//! lines as structured metadata. Examples in the wild:
//!
//! ```text
//! [presence] glyph:⊙ initiator:scott at:2026-04-08T05:00:00Z
//! [maintenance] cycle:47 phase:resolved reclaimed:487k before:950k after:463k elapsed:5120ms
//! [ctx] Δ4t:40s | audit:+5 | needles:330
//! ```
//!
//! # Load-bearing invariant
//!
//! This module is **presentation-only**. It MUST NOT be used to produce
//! events for the dispatcher in `events.rs`. The audit log at
//! `.ostk/audit.jsonl` is the sole source of truth for state changes.
//! Producing events from envelope lines would cause double-posts because
//! the same state change is already written to audit by the kernel.
//!
//! If you're reading this and considering adding an
//! `envelope_to_event()` function: stop. Route through audit.

/// One parsed envelope line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvelopeLine {
    /// The bracketed keyword, e.g. `presence` or `maintenance`.
    pub keyword: String,
    /// Ordered key:value pairs. Order matters for rendering.
    pub fields: Vec<(String, String)>,
}

impl EnvelopeLine {
    /// Render the envelope as its canonical single-line form.
    /// Used by tests and symmetric with `render_fields`; call sites will
    /// emerge as PR-B builds on the parser.
    #[allow(dead_code)]
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(32 + self.keyword.len());
        out.push('[');
        out.push_str(&self.keyword);
        out.push(']');
        for (k, v) in &self.fields {
            out.push(' ');
            out.push_str(k);
            out.push(':');
            out.push_str(v);
        }
        out
    }

    /// Render the fields only (no `[keyword]` prefix) as `k:v k:v` monospace-ready.
    pub fn render_fields(&self) -> String {
        let mut out = String::new();
        for (i, (k, v)) in self.fields.iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            out.push_str(k);
            out.push(':');
            out.push_str(v);
        }
        out
    }
}

/// Split kernel verb output into a body string and a list of envelope lines.
///
/// **Presentation-only** — see module docs. Do not produce events from the
/// returned envelopes; audit.jsonl is the only source of truth for state.
///
/// Non-envelope lines are preserved in `body` in their original order, with
/// original newlines between them. Envelope lines are removed from `body`
/// and returned separately. If a line *looks* like an envelope but fails
/// strict grammar, it stays in `body` verbatim.
pub fn split_body(text: &str) -> (String, Vec<EnvelopeLine>) {
    let mut body_lines: Vec<&str> = Vec::new();
    let mut envelopes: Vec<EnvelopeLine> = Vec::new();

    for line in text.lines() {
        match parse_envelope_line(line) {
            Some(env) => envelopes.push(env),
            None => body_lines.push(line),
        }
    }

    // Preserve trailing newline presence from the original text.
    let body = body_lines.join("\n");
    (body, envelopes)
}

/// Try to parse a single line as an envelope. Returns `None` if the line
/// doesn't strictly match the grammar.
fn parse_envelope_line(line: &str) -> Option<EnvelopeLine> {
    let line = line.trim_end_matches(['\r']);
    // Must start with `[` and contain `]`.
    let bytes = line.as_bytes();
    if bytes.first() != Some(&b'[') {
        return None;
    }
    let close = bytes.iter().position(|&b| b == b']')?;
    if close == 1 {
        // `[]` with empty keyword — reject.
        return None;
    }

    let keyword = &line[1..close];
    if !valid_ident(keyword) {
        return None;
    }

    let rest = &line[close + 1..];
    let rest = rest.trim_start_matches(' ');

    // No fields is allowed: `[keyword]` or `[keyword] ` both valid.
    if rest.is_empty() {
        return Some(EnvelopeLine {
            keyword: keyword.to_string(),
            fields: Vec::new(),
        });
    }

    // Fields must be space-separated `k:v` tokens with no embedded spaces
    // in the value. Split on ASCII space — the kernel's strict grammar
    // rejects quoted values, so any whitespace terminates a token.
    let mut fields: Vec<(String, String)> = Vec::new();
    for token in rest.split(' ') {
        if token.is_empty() {
            // Multiple spaces — tolerate quietly.
            continue;
        }
        let colon = token.find(':')?;
        if colon == 0 {
            // `:value` — no key.
            return None;
        }
        let key = &token[..colon];
        let value = &token[colon + 1..];
        if !valid_ident(key) {
            return None;
        }
        if value.is_empty() {
            return None;
        }
        fields.push((key.to_string(), value.to_string()));
    }

    Some(EnvelopeLine {
        keyword: keyword.to_string(),
        fields,
    })
}

/// Lowercase ASCII identifier: `[a-z][a-z0-9_]*`.
fn valid_ident(s: &str) -> bool {
    let mut it = s.bytes();
    match it.next() {
        Some(b) if b.is_ascii_lowercase() => {}
        _ => return false,
    }
    it.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

// ─────────────────────────────────────────────────────────────────────────
// Tests
// ─────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presence_canonical_pending() {
        let line = "[presence] glyph:⊙ initiator:scott at:2026-04-08T05:00:00Z";
        let parsed = parse_envelope_line(line).expect("should parse");
        assert_eq!(parsed.keyword, "presence");
        assert_eq!(parsed.fields.len(), 3);
        assert_eq!(parsed.fields[0], ("glyph".into(), "⊙".into()));
        assert_eq!(parsed.fields[1], ("initiator".into(), "scott".into()));
        assert_eq!(
            parsed.fields[2],
            ("at".into(), "2026-04-08T05:00:00Z".into())
        );
    }

    #[test]
    fn presence_canonical_on() {
        let line = "[presence] glyph:● initiator:scott confirmer:hearth since:2026-04-08T05:02:30Z";
        let parsed = parse_envelope_line(line).expect("should parse");
        assert_eq!(parsed.keyword, "presence");
        assert_eq!(parsed.fields[0].1, "●");
        assert_eq!(parsed.fields[2].0, "confirmer");
        assert_eq!(parsed.fields[2].1, "hearth");
    }

    #[test]
    fn maintenance_resolved() {
        let line = "[maintenance] cycle:47 phase:resolved reclaimed:487k before:950k after:463k elapsed:5120ms";
        let parsed = parse_envelope_line(line).expect("should parse");
        assert_eq!(parsed.keyword, "maintenance");
        assert_eq!(parsed.fields.len(), 6);
        assert_eq!(parsed.fields[0], ("cycle".into(), "47".into()));
        assert_eq!(parsed.fields[1], ("phase".into(), "resolved".into()));
    }

    #[test]
    fn maintenance_active() {
        let line =
            "[maintenance] cycle:47 phase:active kind:clear_tool_uses ack:ok expect:system_warning";
        let parsed = parse_envelope_line(line).expect("should parse");
        assert_eq!(parsed.fields.len(), 5);
        assert_eq!(parsed.fields[2], ("kind".into(), "clear_tool_uses".into()));
    }

    #[test]
    fn keyword_only_no_fields() {
        let parsed = parse_envelope_line("[presence]").expect("should parse");
        assert_eq!(parsed.keyword, "presence");
        assert!(parsed.fields.is_empty());
    }

    #[test]
    fn rejects_empty_keyword() {
        assert!(parse_envelope_line("[]").is_none());
        assert!(parse_envelope_line("[] foo:bar").is_none());
    }

    #[test]
    fn rejects_missing_close_bracket() {
        assert!(parse_envelope_line("[presence glyph:⊙").is_none());
    }

    #[test]
    fn rejects_uppercase_keyword() {
        assert!(parse_envelope_line("[Presence] glyph:●").is_none());
    }

    #[test]
    fn rejects_non_envelope_text() {
        assert!(parse_envelope_line("hello world").is_none());
        assert!(parse_envelope_line("").is_none());
        assert!(parse_envelope_line("  [presence]").is_none()); // leading whitespace
    }

    #[test]
    fn rejects_key_with_no_value() {
        assert!(parse_envelope_line("[presence] glyph:").is_none());
    }

    #[test]
    fn rejects_value_with_no_key() {
        assert!(parse_envelope_line("[presence] :scott").is_none());
    }

    #[test]
    fn rejects_token_with_no_colon() {
        assert!(parse_envelope_line("[presence] glyph scott").is_none());
    }

    #[test]
    fn rejects_uppercase_key() {
        assert!(parse_envelope_line("[presence] Glyph:⊙").is_none());
    }

    #[test]
    fn allows_key_with_underscores_and_digits() {
        let parsed = parse_envelope_line("[ctx] foo_bar:1 k2:v3").expect("should parse");
        assert_eq!(parsed.fields[0], ("foo_bar".into(), "1".into()));
        assert_eq!(parsed.fields[1], ("k2".into(), "v3".into()));
    }

    #[test]
    fn iso_timestamps_in_values_ok() {
        // ISO 8601 timestamps contain `:` — but since we only split on the
        // first `:` of a token (not spaces), this works because the whole
        // timestamp is one token.
        let parsed =
            parse_envelope_line("[presence] at:2026-04-08T05:00:00Z").expect("should parse");
        assert_eq!(parsed.fields[0].1, "2026-04-08T05:00:00Z");
    }

    #[test]
    fn split_body_separates_envelopes_from_text() {
        let input = "daemon alive\n\
                     [presence] glyph:● initiator:scott confirmer:hearth since:2026-04-08T05:02:30Z\n\
                     3 needles open\n\
                     [maintenance] cycle:5 phase:active kind:manual ack:ok";
        let (body, envelopes) = split_body(input);
        assert_eq!(body, "daemon alive\n3 needles open");
        assert_eq!(envelopes.len(), 2);
        assert_eq!(envelopes[0].keyword, "presence");
        assert_eq!(envelopes[1].keyword, "maintenance");
    }

    #[test]
    fn split_body_envelope_at_start() {
        let input = "[presence] glyph:⊙\nrest of output\nmore text";
        let (body, envelopes) = split_body(input);
        assert_eq!(body, "rest of output\nmore text");
        assert_eq!(envelopes.len(), 1);
    }

    #[test]
    fn split_body_envelope_at_end() {
        let input = "some output\nmore output\n[ctx] foo:bar";
        let (body, envelopes) = split_body(input);
        assert_eq!(body, "some output\nmore output");
        assert_eq!(envelopes.len(), 1);
        assert_eq!(envelopes[0].keyword, "ctx");
    }

    #[test]
    fn split_body_no_envelopes() {
        let input = "hello\nworld";
        let (body, envelopes) = split_body(input);
        assert_eq!(body, "hello\nworld");
        assert!(envelopes.is_empty());
    }

    #[test]
    fn split_body_only_envelopes() {
        let input = "[presence] glyph:⊙\n[maintenance] cycle:1 phase:active kind:manual ack:ok";
        let (body, envelopes) = split_body(input);
        assert_eq!(body, "");
        assert_eq!(envelopes.len(), 2);
    }

    #[test]
    fn split_body_malformed_envelope_stays_in_body() {
        // Looks envelope-y but fails grammar — should end up in body.
        let input = "normal line\n[Presence] oops:uppercase\n[valid] k:v";
        let (body, envelopes) = split_body(input);
        assert!(body.contains("[Presence] oops:uppercase"));
        assert_eq!(envelopes.len(), 1);
        assert_eq!(envelopes[0].keyword, "valid");
    }

    #[test]
    fn unicode_glyphs_preserved_byte_for_byte() {
        let parsed = parse_envelope_line("[presence] glyph:⏻").expect("should parse");
        assert_eq!(parsed.fields[0].1, "⏻");
        let parsed = parse_envelope_line("[presence] glyph:⊙").expect("should parse");
        assert_eq!(parsed.fields[0].1, "⊙");
        let parsed = parse_envelope_line("[presence] glyph:●").expect("should parse");
        assert_eq!(parsed.fields[0].1, "●");
    }

    #[test]
    fn render_roundtrip() {
        let line = "[maintenance] cycle:5 phase:resolved reclaimed:100k elapsed:500ms";
        let parsed = parse_envelope_line(line).expect("should parse");
        assert_eq!(parsed.render(), line);
    }

    #[test]
    fn render_fields_only() {
        let parsed =
            parse_envelope_line("[presence] glyph:● initiator:scott").expect("should parse");
        assert_eq!(parsed.render_fields(), "glyph:● initiator:scott");
    }

    #[test]
    fn carriage_return_tolerated() {
        // Shell output from bash sometimes has trailing \r.
        let parsed = parse_envelope_line("[presence] glyph:⊙\r").expect("should parse");
        assert_eq!(parsed.fields[0].1, "⊙");
    }

    #[test]
    fn tolerates_extra_spaces_between_fields() {
        // Multiple spaces between fields should be tolerated (real kernel output
        // sometimes has alignment padding).
        let parsed =
            parse_envelope_line("[presence] glyph:⊙  initiator:scott").expect("should parse");
        assert_eq!(parsed.fields.len(), 2);
    }
}
