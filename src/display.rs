//! Safe rendering of operator-supplied text: an edge's `name`, or its `url`
//! (after [`crate::config`] has already stripped any userinfo from it).
//! Both come straight from the static TOML config file with no character
//! restriction beyond what a unique TOML string or a valid URL already
//! requires — an operator could put a raw control byte, an ANSI escape
//! sequence, or a many-megabyte string in `[[edge]].name` — so the display
//! call sites (the startup banner, and the `503` body naming failed edges)
//! are the layer responsible for defending themselves, not the config
//! parser (SYNC-PUBLIC-API).
//!
//! This module is display-only. Nothing here runs anywhere near building
//! the request sync actually sends: an edge's `Authorization` header, its
//! dialed URL, and the canonical `Cache-Group-Invalidation` value sync
//! forwards are all built and sent exactly as configured or received,
//! completely untouched by [`sanitize_for_display`].

use std::fmt::Write as _;

/// Cap applied when displaying an edge name: the startup banner, and the
/// `503` body naming failed edges.
pub const MAX_NAME_DISPLAY_LEN: usize = 200;

/// Cap applied when displaying an edge URL (the startup banner). Longer
/// than [`MAX_NAME_DISPLAY_LEN`] because a legitimate URL — path and query
/// string included — is routinely longer than a short operator-chosen
/// label.
pub const MAX_URL_DISPLAY_LEN: usize = 500;

/// Render `input` safely for a terminal banner line or an HTTP response
/// body.
///
/// Every ASCII control byte (`0x00..=0x1F` and `0x7F` — including CR/LF,
/// which could otherwise inject a fake extra banner or log line, and ESC,
/// which could otherwise forge a terminal escape sequence) is replaced by a
/// visible escape (`\n`, `\r`, `\t`, or `\xHH`), and the result is
/// truncated to at most `max_chars` Unicode scalar values — never in the
/// middle of a multi-byte character — with a trailing `…` marker when
/// truncation happened. A short, control-character-free name or URL (every
/// example in this crate's own docs and test fixtures) passes through
/// completely unchanged.
#[must_use]
pub fn sanitize_for_display(input: &str, max_chars: usize) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            c if (c as u32) < 0x20 || c as u32 == 0x7F => {
                let _ = write!(escaped, "\\x{:02x}", c as u32);
            }
            c => escaped.push(c),
        }
    }

    if escaped.chars().count() <= max_chars {
        escaped
    } else {
        let mut truncated: String = escaped.chars().take(max_chars).collect();
        truncated.push('…');
        truncated
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ordinary_name_passes_through_unchanged() {
        assert_eq!(sanitize_for_display("paris", MAX_NAME_DISPLAY_LEN), "paris");
    }

    #[test]
    fn an_ordinary_url_passes_through_unchanged() {
        let url = "https://edge-paris.example/.well-known/radis/invalidate?shard=3";
        assert_eq!(sanitize_for_display(url, MAX_URL_DISPLAY_LEN), url);
    }

    #[test]
    fn newline_and_carriage_return_are_escaped_not_literal() {
        let rendered = sanitize_for_display("paris\nFAKE 204 tokyo\r\n", 200);
        assert_eq!(rendered, "paris\\nFAKE 204 tokyo\\r\\n");
        assert!(!rendered.contains('\n'));
        assert!(!rendered.contains('\r'));
    }

    #[test]
    fn tab_is_escaped() {
        assert_eq!(sanitize_for_display("a\tb", 200), "a\\tb");
    }

    #[test]
    fn other_control_bytes_including_esc_are_hex_escaped() {
        // 0x1b is ESC, which a terminal could otherwise interpret as the
        // start of a color/cursor escape sequence; 0x07 is BEL.
        let rendered = sanitize_for_display("edge\x1b[31mRED\x07", 200);
        assert_eq!(rendered, "edge\\x1b[31mRED\\x07");
    }

    #[test]
    fn del_is_hex_escaped() {
        assert_eq!(sanitize_for_display("a\x7fb", 200), "a\\x7fb");
    }

    #[test]
    fn a_string_under_the_cap_is_not_truncated() {
        let s = "a".repeat(50);
        assert_eq!(sanitize_for_display(&s, 200), s);
    }

    #[test]
    fn a_string_over_the_cap_is_truncated_with_a_marker() {
        let s = "a".repeat(300);
        let rendered = sanitize_for_display(&s, 200);
        assert_eq!(rendered.chars().count(), 201); // 200 chars + the marker
        assert!(rendered.ends_with('…'));
        assert!(rendered.starts_with(&"a".repeat(200)));
    }

    #[test]
    fn truncation_never_splits_a_multi_byte_character() {
        // Every character is multi-byte in UTF-8; a byte-oriented truncation
        // (e.g. naive `&s[..max_chars]`) would panic or produce invalid
        // UTF-8 here.
        let s = "🎉".repeat(10);
        let rendered = sanitize_for_display(&s, 3);
        assert_eq!(rendered, format!("{}…", "🎉".repeat(3)));
    }

    #[test]
    fn exactly_at_the_cap_is_not_truncated() {
        let s = "a".repeat(200);
        assert_eq!(sanitize_for_display(&s, 200), s);
    }

    #[test]
    fn empty_input_is_empty_output() {
        assert_eq!(sanitize_for_display("", 200), "");
    }
}
