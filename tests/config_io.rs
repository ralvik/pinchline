//! `Error::Io` carries the path and the underlying `std::io::Error`.

use std::error::Error;
use std::path::PathBuf;

use pinchline::config::{self, Config};
use pinchline::metrics::Metrics;

fn no_env(_: &str) -> Option<String> {
    None
}

#[tokio::test]
async fn config_io_error_has_source_and_path() {
    let missing: PathBuf = std::env::temp_dir().join(format!(
        "pinchline-config-io-test-{}-does-not-exist.toml",
        std::process::id()
    ));
    let err = Config::load(&missing, &no_env).await.unwrap_err();

    let io = match &err {
        config::Error::Io { path, source } => Some((path, source)),
        _ => None,
    };
    let (path, source) = io.expect("a missing file must yield config::Error::Io");
    let path: &PathBuf = path;
    let source: &std::io::Error = source;
    assert_eq!(path, &missing);
    assert_eq!(source.kind(), std::io::ErrorKind::NotFound);

    assert!(Error::source(&err).is_some(), "Io must expose its source");
    assert!(
        err.to_string().contains(&missing.display().to_string()),
        "`{err}` must mention {}",
        missing.display()
    );
    assert_eq!(err.key(), None);
}

fn assert_send<T: Send>(_: &T) {}

/// The futures are built and dropped without being polled: only their type matters, and a
/// future that stops being `Send` cannot be spawned on the multi-threaded runtime.
#[test]
fn config_load_and_run_futures_are_send() {
    let path = PathBuf::from("pinchline-send-check.toml");
    let load = Config::load(&path, &no_env);
    assert_send(&load);
    drop(load);

    let run = pinchline::run(&path, std::future::pending(), Metrics::new());
    assert_send(&run);
    drop(run);
}

const MINIMAL: &str = "listen_addr = \"127.0.0.1:8000\"\n[pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";

#[tokio::test]
async fn parse_and_load_accept_owned_and_borrowed_arguments() {
    let from_str = Config::parse(MINIMAL, &no_env).unwrap();
    let from_string = Config::parse(String::from(MINIMAL), &no_env).unwrap();
    assert_eq!(from_str.listen_addr, from_string.listen_addr);

    let path: PathBuf = std::env::temp_dir().join(format!(
        "pinchline-config-asref-test-{}.toml",
        std::process::id()
    ));
    std::fs::write(&path, MINIMAL).unwrap();
    let by_ref = Config::load(&path, &no_env).await;
    let by_path = Config::load(path.as_path(), &no_env).await;
    let owned = Config::load(path.clone(), &no_env).await;
    let _ = std::fs::remove_file(&path);

    for loaded in [by_ref, by_path, owned] {
        assert_eq!(loaded.unwrap().listen_addr, from_str.listen_addr);
    }
}
