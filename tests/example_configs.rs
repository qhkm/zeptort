use zeptort::daemon::config::DaemonConfig;

#[test]
fn checked_in_example_configs_parse_and_validate() {
    for path in ["examples/zeptort.toml", "examples/research.toml"] {
        DaemonConfig::from_file(std::path::Path::new(path))
            .unwrap_or_else(|err| panic!("{path} should be a valid daemon config: {err}"));
    }
}
