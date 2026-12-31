//! Parsing of upstream origins into validated `Upstream`s.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

use http::{Uri, uri::Scheme};

use super::validate::invalid;
use super::{Error, HostName, ParseError, Upstream, UpstreamHost, UpstreamId};

pub(super) fn parse_upstreams(
    pool: &str,
    raw: &[String],
    seen: &mut BTreeMap<UpstreamId, String>,
) -> Result<Vec<Upstream>, Error> {
    let key = format!("pools.{pool}.upstreams");
    if raw.is_empty() {
        return Err(invalid(key, "at least one upstream is required"));
    }
    let mut out = Vec::with_capacity(raw.len());
    for url in raw {
        let upstream = url
            .parse::<Upstream>()
            .map_err(|e| invalid(key.clone(), e.reason()))?;
        let id = upstream.identity();
        if let Some(other) = seen.insert(id.clone(), pool.to_owned()) {
            return Err(invalid(
                key,
                format!("upstream `{id}` is already used by pool `{other}`"),
            ));
        }
        out.push(upstream);
    }
    Ok(out)
}

impl FromStr for Upstream {
    type Err = ParseError;

    /// Parses an `http://host[:port]` upstream origin.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError`] when `url` is not a plain `http` origin: a
    /// fragment, trailing slash, credentials, path or query, a missing host, a
    /// port outside `1..=65535`, or a host that is neither an IPv4 literal, a
    /// bracketed IPv6 literal, nor a valid DNS name.
    fn from_str(url: &str) -> Result<Self, ParseError> {
        parse_origin(url).map_err(ParseError)
    }
}

fn parse_origin(url: &str) -> Result<Upstream, &'static str> {
    // Messages never echo the input: it may carry credentials. `Uri` drops
    // fragments silently, so look for `#` in the raw string first.
    if url.contains('#') {
        return Err("a fragment is not allowed (the value is not echoed)");
    }
    if url.ends_with('/') {
        return Err("a trailing slash is not allowed (the value is not echoed)");
    }
    let uri: Uri = url
        .parse()
        .map_err(|_err| "not a valid URL (the value is not echoed)")?;
    if uri.scheme() != Some(&Scheme::HTTP) {
        return Err("scheme must be `http`");
    }
    // `Uri` parses a scheme only in absolute form, which always has an authority.
    let authority = uri
        .authority()
        .expect("an absolute `http` URI always has an authority");
    if authority.as_str().contains('@') {
        return Err("credentials are not allowed");
    }
    if uri.path() != "/" || uri.query().is_some() {
        return Err("only an origin is allowed (no path or query)");
    }
    let host = authority.host();
    if host.is_empty() {
        return Err("host is missing");
    }
    // Parsed by hand: `Authority::port_u16()` returns None for an out-of-range
    // port such as `h:65536`, which would silently become 80.
    let rest = authority
        .as_str()
        .strip_prefix(host)
        .expect("`Authority::host` is a prefix of the authority, which has no credentials here");
    let port = if rest.is_empty() {
        80
    } else {
        rest.strip_prefix(':')
            .and_then(|digits| {
                if digits.bytes().all(|b| b.is_ascii_digit()) {
                    digits.parse::<u16>().ok()
                } else {
                    None
                }
            })
            .filter(|p| *p >= 1)
            .ok_or("port must be an integer in 1..=65535")?
    };
    let (host, text) = parse_host(host)?;
    Ok(Upstream {
        identity: UpstreamId(format!("{text}:{port}")),
        host,
        port,
    })
}

/// Classifies `host` (as `Uri` reports it, IPv6 still bracketed) and returns it
/// with its lower-cased identity text. Reasons are fixed: the input may be
/// sensitive.
fn parse_host(host: &str) -> Result<(UpstreamHost, String), &'static str> {
    if let Some(inner) = host.strip_prefix('[') {
        let inner = inner.strip_suffix(']').ok_or("invalid IPv6 literal")?;
        // `Ipv6Addr` rejects a `%zone` suffix, which has no meaning to a remote peer.
        let ip: Ipv6Addr = inner.parse().map_err(|_err| "invalid IPv6 literal")?;
        // The identity is built from the parsed address, not from the input:
        // `[::1]` and `[0:0:0:0:0:0:0:1]` are one engine and must collide.
        return Ok((UpstreamHost::Ip(IpAddr::V6(ip)), format!("[{ip}]")));
    }
    // `Uri` refuses non-ASCII hosts, and the byte-wise label rules below would
    // reject any byte above 0x7F anyway.
    let lower = host.to_ascii_lowercase();
    let last = lower.rsplit_once('.').map_or(lower.as_str(), |(_, l)| l);
    // A numeric last label must be a full IPv4 address (`1.2.3` would be read
    // as an address by some resolvers), never a DNS name.
    if !last.is_empty() && last.bytes().all(|b| b.is_ascii_digit()) {
        let ip: Ipv4Addr = lower.parse().map_err(|_err| "invalid IPv4 address")?;
        return Ok((UpstreamHost::Ip(IpAddr::V4(ip)), lower));
    }
    // DNS limits: labels of 1-63 bytes, 253 bytes in total.
    let label_ok = |l: &str| {
        (1..=63).contains(&l.len())
            && l.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    };
    if lower.len() > 253 || !lower.split('.').all(label_ok) {
        return Err("invalid DNS name");
    }
    Ok((UpstreamHost::Name(HostName::from_canonical(&lower)), lower))
}
