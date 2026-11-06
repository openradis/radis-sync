//! Bearer authentication for the endpoint sync exposes to producers.
//!
//! Sync is a consumer of the delivery profile's out-of-band invalidation
//! contract (spec §5) here, symmetric with how it is a producer of that
//! same contract against every configured edge ([`crate::fanout`]).
//! Authentication is checked before anything else about the request is
//! read — mirroring `edge/radis-edge/src/wellknown.rs`'s decision exactly,
//! down to the constant-time comparison — so that an unauthenticated caller
//! can never use response differences to learn whether its
//! `Cache-Group-Invalidation` value would have parsed (spec §5.3,
//! "Authentication precedes parsing").

/// The result of checking a request's `Authorization` header against
/// sync's own configured token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthDecision {
    /// The credential is exactly the configured token.
    Ok,
    /// Rejected. The `&'static str` is the `WWW-Authenticate` challenge
    /// value to send back (RFC 9110 §11.6.1).
    Unauthorized(&'static str),
}

/// Check `authorization` (the raw `Authorization` request header value, if
/// present) against `token`.
///
/// Always answers with a 401-shaped [`AuthDecision::Unauthorized`] on
/// rejection, never a 403: RFC 9875's delivery profile §5.3 permits either
/// for a rejected credential, and picking one uniformly (as
/// `edge/radis-edge` already does) keeps this decision a pure function of
/// the two inputs.
#[must_use]
pub fn authenticate(token: &str, authorization: Option<&str>) -> AuthDecision {
    if token.is_empty() {
        return AuthDecision::Unauthorized("Bearer error=\"invalid_token\"");
    }
    let Some(value) = authorization else {
        return AuthDecision::Unauthorized("Bearer");
    };

    let Some(presented) = value.strip_prefix("Bearer ").or_else(|| {
        // RFC 9110 requires the scheme name to be matched case-insensitively.
        let (scheme, rest) = value.split_once(' ')?;
        scheme.eq_ignore_ascii_case("bearer").then_some(rest)
    }) else {
        return AuthDecision::Unauthorized(
            "Bearer error=\"invalid_request\", error_description=\"expected a Bearer credential\"",
        );
    };

    if constant_time_eq(presented.trim().as_bytes(), token.as_bytes()) {
        AuthDecision::Ok
    } else {
        // RFC 6750 §3.1: an invalid token is a 401, not a 403.
        AuthDecision::Unauthorized("Bearer error=\"invalid_token\"")
    }
}

/// Compare two byte strings without leaking the position of the first
/// difference through timing.
///
/// The length is not secret (an attacker can vary its own token freely), so
/// the early length check is deliberate. Identical to
/// `edge/radis-edge/src/wellknown.rs::constant_time_eq`; duplicated rather
/// than shared because there is no crate both sides could depend on without
/// widening either one's dependency surface for four lines of code.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "s3cret-sync-token";

    #[test]
    fn an_empty_configured_credential_never_authenticates() {
        for presented in [
            None,
            Some("Bearer "),
            Some("Bearer \t"),
            Some("Bearer value"),
        ] {
            assert!(matches!(
                authenticate("", presented),
                AuthDecision::Unauthorized(_)
            ));
        }
    }

    #[test]
    fn correct_bearer_token_is_ok() {
        assert_eq!(
            authenticate(TOKEN, Some("Bearer s3cret-sync-token")),
            AuthDecision::Ok
        );
    }

    #[test]
    fn scheme_name_is_case_insensitive() {
        assert_eq!(
            authenticate(TOKEN, Some("bearer s3cret-sync-token")),
            AuthDecision::Ok
        );
    }

    #[test]
    fn missing_credential_is_unauthorized() {
        assert_eq!(
            authenticate(TOKEN, None),
            AuthDecision::Unauthorized("Bearer")
        );
    }

    #[test]
    fn wrong_token_is_unauthorized_with_invalid_token_challenge() {
        assert_eq!(
            authenticate(TOKEN, Some("Bearer wrong")),
            AuthDecision::Unauthorized("Bearer error=\"invalid_token\"")
        );
    }

    #[test]
    fn non_bearer_scheme_is_unauthorized() {
        assert!(matches!(
            authenticate(TOKEN, Some("Basic aGk6dGhlcmU=")),
            AuthDecision::Unauthorized(_)
        ));
        assert!(matches!(
            authenticate(TOKEN, Some("nonsense")),
            AuthDecision::Unauthorized(_)
        ));
    }

    #[test]
    fn constant_time_eq_is_still_an_equality_test() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }
}
