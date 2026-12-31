//! Upstream URL host forms and the typed `Upstream` view.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use pinchline::config::{Config, Upstream, UpstreamHost};

mod config_util;

use config_util::*;

fn single(url: &str) -> Result<Config, pinchline::config::Error> {
    parse(&upstream_doc(url))
}

fn first_upstream(cfg: &Config) -> Result<&Upstream, String> {
    cfg.pools
        .get("chat")
        .and_then(|p| p.upstreams.first())
        .ok_or_else(|| "no upstream".to_owned())
}

fn v4(a: u8, b: u8, c: u8, d: u8) -> UpstreamHost {
    UpstreamHost::Ip(IpAddr::V4(Ipv4Addr::new(a, b, c, d)))
}

fn v6(segments: [u16; 8]) -> UpstreamHost {
    UpstreamHost::Ip(IpAddr::V6(Ipv6Addr::from(segments)))
}

fn name_str(host: &UpstreamHost) -> Option<&str> {
    match host {
        UpstreamHost::Name(name) => Some(name.as_str()),
        UpstreamHost::Ip(_) => None,
    }
}

#[test]
fn config_upstream_host_rules() {
    let label63 = "a".repeat(63);
    let label64 = "a".repeat(64);
    // 63 labels of "abc." (252 characters) plus a final "b": 253 in total.
    let name253 = format!("{}{}", "abc.".repeat(63), "b");
    assert_eq!(name253.len(), 253);
    let name254 = format!("{name253}b");
    assert_eq!(name254.len(), 254);

    let rejected_urls: Vec<String> = vec![
        "http://[]:80".into(),
        "http://[hello]:80".into(),
        "http://[::zz]:80".into(),
        "http://[fe80::1%25eth0]:80".into(),
        "http://*:80".into(),
        "http://a..b:80".into(),
        "http://a,b:80".into(),
        "http://999.999.999.999:80".into(),
        format!("http://{label64}:80"),
        format!("http://{name254}:80"),
        "http://h.:80".into(),
        "http://a b:80".into(),
        "http://\u{e9}.com:80".into(),
        "http://\u{c9}.com:80".into(),
        "http://1.2.3:80".into(),
        "http://a.1:80".into(),
    ];
    for url in &rejected_urls {
        let res = single(url);
        assert!(res.is_err(), "expected {url:?} to be rejected");
        let err = res.unwrap_err();
        assert_eq!(err.key(), Some("pools.chat.upstreams"), "{url:?}");
        assert_no_echo(&err, &[url.as_str()]);
    }

    let cfg = single("http://127.0.0.1:8001").unwrap();
    let u = first_upstream(&cfg).unwrap();
    assert_eq!(*u.host(), v4(127, 0, 0, 1));
    assert_eq!(u.port(), 8001);
    assert_eq!(u.identity().as_str(), "127.0.0.1:8001");

    let cfg = single("http://[::1]").unwrap();
    let u = first_upstream(&cfg).unwrap();
    assert_eq!(*u.host(), v6([0, 0, 0, 0, 0, 0, 0, 1]));
    assert_eq!(u.port(), 80);
    assert_eq!(u.identity().as_str(), "[::1]:80");

    let cfg = single("http://my-host_1.example.com:9000").unwrap();
    let u = first_upstream(&cfg).unwrap();
    assert_eq!(name_str(u.host()), Some("my-host_1.example.com"));
    assert_eq!(u.port(), 9000);

    let cfg = single("http://H.Example.COM:9000").unwrap();
    let u = first_upstream(&cfg).unwrap();
    assert_eq!(name_str(u.host()), Some("h.example.com"));
    assert_eq!(u.identity().as_str(), "h.example.com:9000");

    let cfg = single("HTTP://h:80").unwrap();
    let u = first_upstream(&cfg).unwrap();
    assert_eq!(name_str(u.host()), Some("h"));
    assert_eq!(u.identity().as_str(), "h:80");

    let cfg = single(&format!("http://{label63}:80")).unwrap();
    assert_eq!(
        name_str(first_upstream(&cfg).unwrap().host()),
        Some(label63.as_str())
    );

    let cfg = single(&format!("http://{name253}:80")).unwrap();
    assert_eq!(
        name_str(first_upstream(&cfg).unwrap().host()),
        Some(name253.as_str())
    );

    let cfg = single("http://localhost").unwrap();
    let u = first_upstream(&cfg).unwrap();
    assert_eq!(name_str(u.host()), Some("localhost"));
    assert_eq!(u.port(), 80);
}

#[test]
fn config_upstream_exposes_typed_host_and_port() {
    let cfg = parse(&upstreams_doc(&[
        "http://10.0.0.1:8001",
        "http://[2001:db8::1]:8002",
        "http://Engine-A.local:8003",
        "http://engine-b",
    ]))
    .unwrap();
    let ups = &cfg.pools.get("chat").unwrap().upstreams;
    let got: Vec<(&str, String, u16)> = ups
        .iter()
        .map(|u| (u.identity().as_str(), u.host().to_string(), u.port()))
        .collect();
    assert_eq!(
        got,
        vec![
            ("10.0.0.1:8001", "10.0.0.1".to_owned(), 8001),
            ("[2001:db8::1]:8002", "[2001:db8::1]".to_owned(), 8002),
            ("engine-a.local:8003", "engine-a.local".to_owned(), 8003),
            ("engine-b:80", "engine-b".to_owned(), 80),
        ]
    );
}

#[test]
fn config_upstream_ipv6_identity_is_canonical() {
    // The identity guards against listing one engine twice, so two spellings
    // of the same address must produce the same identity.
    let cfg = single("http://[0:0:0:0:0:0:0:1]:8001").unwrap();
    assert_eq!(
        first_upstream(&cfg).unwrap().identity().as_str(),
        "[::1]:8001"
    );
    let cfg = single("http://[2001:DB8:0:0:0:0:0:1]").unwrap();
    assert_eq!(
        first_upstream(&cfg).unwrap().identity().as_str(),
        "[2001:db8::1]:80"
    );

    let res = parse(&upstreams_doc(&[
        "http://[::1]:8001",
        "http://[0:0:0:0:0:0:0:1]:8001",
    ]));
    let err = res.expect_err("two spellings of one address must collide");
    assert_eq!(err.key(), Some("pools.chat.upstreams"));
}

#[test]
fn upstream_parses_from_an_origin_without_a_config() {
    let accepted = [
        ("http://127.0.0.1:8001", "127.0.0.1", 8001, "127.0.0.1:8001"),
        ("http://[::1]", "[::1]", 80, "[::1]:80"),
        (
            "HTTP://Engine-A.local:9000",
            "engine-a.local",
            9000,
            "engine-a.local:9000",
        ),
    ];
    for (url, host, port, identity) in accepted {
        let parsed = url.parse::<Upstream>();
        assert!(parsed.is_ok(), "{url:?} must be accepted");
        let Ok(upstream) = parsed else { continue };
        assert_eq!(upstream.host().to_string(), host, "{url}");
        assert_eq!(upstream.port(), port, "{url}");
        assert_eq!(upstream.identity().as_str(), identity, "{url}");
    }

    let rejected_urls = [
        "https://example.com",
        "http://example.com/x",
        "http://example.com/",
        "http://example.com?q=1",
        "http://example.com#f",
        "http://user:pw@example.com",
        "http://h:0",
        "http://h:65536",
        "http://",
        "example.com:8001",
        "",
    ];
    for url in rejected_urls {
        assert!(url.parse::<Upstream>().is_err(), "{url:?} must be rejected");
    }
}

#[test]
fn upstream_parse_error_never_echoes_the_input() {
    for url in [
        "http://user:LEAKPW@host.example:80",
        "http://host.example:80/LEAKPATH",
        "ftp://LEAKHOST.example",
        "LEAKPW not a url",
    ] {
        let err = url.parse::<Upstream>().unwrap_err();
        assert_no_echo(&err, &["LEAKPW", "LEAKPATH", "LEAKHOST", "host.example"]);
    }
}

#[test]
fn upstream_host_displays_like_its_identity_host_part() {
    for url in [
        "http://127.0.0.1:8001",
        "http://[2001:db8::1]:8002",
        "http://Engine-A.local:8003",
        "http://localhost",
    ] {
        let upstream = url.parse::<Upstream>().unwrap();
        let identity = upstream.identity().as_str();
        // The identity is `<host>:<port>`; the port is the part after the last colon,
        // which stays correct for a bracketed IPv6 host.
        let host_part = identity.rsplit_once(':').unwrap().0;
        assert_eq!(upstream.host().to_string(), host_part, "{url}");
    }
}

#[test]
fn config_upstream_in_two_pools_rejected() {
    let with = |ua: &str, ub: &str| {
        let a = pool("a", &pool_fields("[\"ma\"]", &url_list(&[ua]), "4"));
        let b = pool("b", &pool_fields("[\"mb\"]", &url_list(&[ub]), "4"));
        doc("", &format!("{a}\n{b}"), "")
    };

    // Control: different ports are fine.
    parse(&with("http://127.0.0.1:8001", "http://127.0.0.1:8002")).unwrap();

    let dup = [
        ("http://127.0.0.1:8001", "http://127.0.0.1:8001"),
        ("http://Host.Example:8001", "http://host.example:8001"),
        ("http://host.example", "http://host.example:80"),
        ("http://HOST.example:80", "http://host.example"),
    ];
    for (ua, ub) in dup {
        let err = rejected(&with(ua, ub)).unwrap();
        assert_eq!(err.key(), Some("pools.b.upstreams"), "{ua} / {ub}");
    }
}

#[test]
fn config_upstream_url_rules() {
    let with = upstream_doc;

    let accepted = [
        ("http://127.0.0.1:8001", "127.0.0.1:8001"),
        ("http://example.com", "example.com:80"),
        ("http://example.com:80", "example.com:80"),
        ("http://Example.COM:8001", "example.com:8001"),
        ("http://[::1]:8001", "[::1]:8001"),
        ("http://[::1]", "[::1]:80"),
    ];
    for (url, identity) in accepted {
        let cfg = parse(&with(url)).unwrap();
        let ups = &chat(&cfg).unwrap().upstreams;
        assert_eq!(ups.len(), 1, "{url}");
        assert_eq!(ups[0].identity().as_str(), identity, "{url}");
        assert_eq!(ups[0].identity().to_string(), identity, "{url}");
    }

    let rejected_urls = [
        "https://example.com:8001",
        "http://example.com:8001/x",
        "http://example.com:8001?q=1",
        "http://user:pw@example.com:8001",
        "http://user@example.com:8001",
        "http://:8001",
        "http://",
        "not a url",
        "ftp://example.com:21",
        "example.com:8001",
        "",
    ];
    for url in rejected_urls {
        let err = rejected(&with(url)).unwrap();
        assert_eq!(err.key(), Some("pools.chat.upstreams"), "{url:?}");
    }

    // An empty upstream list is rejected as well.
    let empty = chat_doc(M1, "[]", "4");
    let err = rejected(&empty).unwrap();
    assert_eq!(err.key(), Some("pools.chat.upstreams"));
}

#[test]
fn config_upstream_port_range_rules() {
    for url in ["http://h:65536", "http://h:99999", "http://h:0"] {
        let err = rejected(&upstream_doc(url)).unwrap();
        assert_eq!(err.key(), Some("pools.chat.upstreams"), "{url:?}");
    }
    for (url, identity) in [("http://h:1", "h:1"), ("http://h:65535", "h:65535")] {
        let cfg = parse(&upstream_doc(url)).unwrap();
        let ups = &chat(&cfg).unwrap().upstreams;
        assert_eq!(ups.len(), 1, "{url}");
        assert_eq!(ups[0].identity().as_str(), identity, "{url}");
    }
}

#[test]
fn config_upstream_errors_never_echo_credentials() {
    let url = "http://user:secretpw@h:80";
    let err = rejected(&upstream_doc(url)).unwrap();
    assert_eq!(err.key(), Some("pools.chat.upstreams"));
    assert_no_echo(&err, &["secretpw", url]);
}

#[test]
fn config_upstream_fragment_rejected() {
    for url in [
        "http://h:80#FRAGSECRET",
        "http://h:80/#FRAGSECRET",
        "http://h:80#",
    ] {
        let err = rejected(&upstream_doc(url)).unwrap();
        assert_eq!(err.key(), Some("pools.chat.upstreams"), "{url:?}");
        assert_no_echo(&err, &[url, "h:80#", "FRAGSECRET"]);
    }
}

#[test]
fn config_upstream_trailing_slash_rejected() {
    for url in ["http://h:80/", "http://h/"] {
        let err = rejected(&upstream_doc(url)).unwrap();
        assert_eq!(err.key(), Some("pools.chat.upstreams"), "{url:?}");
        assert_no_echo(&err, &[url]);
    }
    // Control: without the slash both spellings are accepted (separate configs).
    for url in ["http://h:80", "http://h"] {
        let cfg = parse(&upstream_doc(url)).unwrap();
        let ups = &chat(&cfg).unwrap().upstreams;
        assert_eq!(ups.len(), 1, "{url}");
        assert_eq!(ups[0].identity().as_str(), "h:80", "{url}");
    }
}

#[test]
fn config_duplicate_upstream_in_same_pool_rejected() {
    let with = |a: &str, b: &str| upstreams_doc(&[a, b]);
    // Control: two distinct upstreams are fine.
    parse(&with("http://h:80", "http://h:81")).unwrap();

    for (a, b) in [
        ("http://h:80", "http://h:80"),
        ("http://H:80", "http://h"),
        ("http://h", "http://H:80"),
    ] {
        let err = rejected(&with(a, b)).unwrap();
        assert_eq!(err.key(), Some("pools.chat.upstreams"), "{a} {b}");
        assert_no_echo(&err, &["http://"]);
    }
}
