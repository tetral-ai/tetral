#![cfg(test)]

use tetral_observability::DiagnosticConfig;

#[test]
fn the_collector_endpoint_is_accepted_only_as_a_whole_http_or_https_url() {
    let endpoints = [
        "http://collector:4317",
        "https://collector:4317",
        "http://collector",
        "http://[::1]:4317",
        "http://collector:abc",
        "http://collector:99999",
        "http://collector:",
        "http://:4317",
        "ftp://collector:4317",
        "collector:4317",
        "http://col lector:4317",
        "http://[]:4317",
        "http://[zz]:4317",
        "http://[1.2.3.4]:4317",
        "http://[::1%25eth0]:4317",
        "http://[::1]x:4317",
        "http://[::1:4317",
        "http://[::1]]:4317",
        "https://[2001:db8::1]",
        "http://[::1]:abc",
    ];
    let accepted: Vec<(&str, bool)> = endpoints
        .iter()
        .map(|endpoint| {
            let config = DiagnosticConfig::from_env(|key| {
                (key == "OTEL_EXPORTER_OTLP_ENDPOINT").then(|| (*endpoint).to_owned())
            });
            (*endpoint, config.is_ok())
        })
        .collect();
    assert_eq!(
        accepted,
        vec![
            ("http://collector:4317", true),
            ("https://collector:4317", true),
            ("http://collector", true),
            ("http://[::1]:4317", true),
            ("http://collector:abc", false),
            ("http://collector:99999", false),
            ("http://collector:", true),
            ("http://:4317", false),
            ("ftp://collector:4317", false),
            ("collector:4317", false),
            ("http://col lector:4317", false),
            ("http://[]:4317", false),
            ("http://[zz]:4317", false),
            ("http://[1.2.3.4]:4317", false),
            ("http://[::1%25eth0]:4317", false),
            ("http://[::1]x:4317", false),
            ("http://[::1:4317", false),
            ("http://[::1]]:4317", false),
            ("https://[2001:db8::1]", true),
            ("http://[::1]:abc", false),
        ]
    );
}
