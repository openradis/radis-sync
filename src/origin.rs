//! URI-origin parsing and normalization for `RADIS-Invalidation-Origin`
//! (delivery profile §5.2.1) and the `[auth].invalidate_origins` allowlist
//! it is checked against (§5.2.2).
//!
//! Semantic normalization and Structured Fields decoding are shared through
//! `radis-http`; this module keeps only sync's `Option<String>` adapter.

/// Parse a full URI origin string — `scheme "://" host [ ":" port ]`, and
/// nothing else — into its normalized form.
///
/// Rejects anything that is not exactly a serializable URI origin: no
/// scheme, no authority, a userinfo component (`user@host` is not part of
/// an origin, RFC 9110 §4.3.1), or any path/query/fragment beyond an empty
/// (or bare `/`) path.
#[must_use]
pub fn parse_uri_origin(raw: &str) -> Option<String> {
    radis_http::UriOrigin::parse(raw)
        .ok()
        .map(|origin| origin.to_string())
}

/// Parse a `RADIS-Invalidation-Origin` field value: one RFC 9651
/// String Item. The shared parser ignores well-formed unknown parameters,
/// rejects malformed parameters and List-shaped input, then normalizes the
/// URI origin.
#[must_use]
pub fn parse_invalidation_origin_field(raw: &str) -> Option<String> {
    radis_http::parse_invalidation_origin_field(raw)
        .ok()
        .map(|origin| origin.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_a_bare_scheme_and_authority() {
        assert_eq!(
            parse_uri_origin("https://shop.example").as_deref(),
            Some("https://shop.example")
        );
        assert_eq!(
            parse_uri_origin("https://shop.example/").as_deref(),
            Some("https://shop.example")
        );
    }

    #[test]
    fn normalizes_case_and_default_port() {
        assert_eq!(
            parse_uri_origin("https://Shop.Example:443").as_deref(),
            Some("https://shop.example")
        );
        assert_eq!(
            parse_uri_origin("HTTP://Shop.Example:80").as_deref(),
            Some("http://shop.example")
        );
        assert_eq!(
            parse_uri_origin("https://shop.example:8443").as_deref(),
            Some("https://shop.example:8443")
        );
    }

    #[test]
    fn rejects_anything_beyond_scheme_and_authority() {
        for bad in [
            "shop.example",
            "https://",
            "https://shop.example/path",
            "https://shop.example?x=1",
            "https://user@shop.example",
            "not a url at all",
            "",
        ] {
            assert!(parse_uri_origin(bad).is_none(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn field_parser_reuses_the_shared_string_item_grammar() {
        assert_eq!(
            parse_invalidation_origin_field("\"https://shop.example\"").as_deref(),
            Some("https://shop.example")
        );
        for bad in [
            "not-quoted",
            "\"https://a\", \"https://b\"",
            "\"shop.example\"",
            "",
        ] {
            assert!(
                parse_invalidation_origin_field(bad).is_none(),
                "{bad:?} must be rejected"
            );
        }
    }
}
