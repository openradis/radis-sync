#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(input) = std::str::from_utf8(data) else {
        return;
    };

    // Every requested environment variable resolves to one legal token;
    // the fuzz input owns the TOML structure, values, URLs, and bounds.
    let _ = radis_sync::config::Config::from_str_with_env(input, |_| {
        Some("fuzz-placeholder-token".to_owned())
    });
});
