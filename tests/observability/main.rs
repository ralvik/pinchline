//! `GET /metrics` on a serving proxy: the content type, the count of every outcome, the series
//! across reloads and while they drain, the drain and reload gauges and the capacity gauges. And
//! the access log: the one line each request leaves, its fields, and what it never holds.
//!
//! The proxy runs in-process on one current-thread runtime, bound to port 0, with an admin
//! listener, in front of mock engines whose SSE streams stay open until the test opens their gate.
//! Time is never paused: every wait is for an event, a deadline of the proxy included, under
//! `IO_TIMEOUT`, which only tells "never" from "late". The one fixed window shows that a request
//! stays queued while another holds the only slot.

mod access_log;
#[path = "../common/mod.rs"]
mod common;
mod exposition;
mod outcomes;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use common::{
    ConfigBuilder, IO_TIMEOUT, Mock, ProxyHandle, RawClient, Step, TestResult, client_sending,
    exchange, gated_stream, read_then, send_stream, serve_proxy, started,
};
use pinchline::config::Config;
use pinchline::metrics::Outcome;
use pinchline::server::Server;
use tokio::sync::Notify;
use tokio::time::timeout;

const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

const REQUESTS: &str = "pinchline_requests_total";

/// A sample's name and its labels, in an order of their own so that equal sets compare equal.
type Series = (String, Vec<(String, String)>);

fn series(name: &str, labels: &[(&str, &str)]) -> Series {
    let mut labels: Vec<(String, String)> = labels
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    labels.sort();
    (name.to_owned(), labels)
}

/// One scrape, parsed: the families declared and every sample as written.
#[derive(Debug)]
struct Scrape {
    text: String,
    families: BTreeSet<String>,
    samples: BTreeMap<Series, String>,
}

impl Scrape {
    /// Parses `text`, refusing what the exposition format forbids.
    ///
    /// That is a family declared twice, a sample outside the block of its family, the same series
    /// twice, or no final newline.
    fn parse(text: String) -> TestResult<Self> {
        if !text.ends_with('\n') {
            return Err("the exposition must end with a newline".into());
        }
        let mut families = BTreeSet::new();
        let mut samples = BTreeMap::new();
        // The family whose block is open, and whether it is a histogram.
        let mut open: Option<(String, bool)> = None;
        let mut lines = text.lines();
        while let Some(line) = lines.next() {
            if let Some(help) = line.strip_prefix("# HELP ") {
                let family = help.split(' ').next().unwrap_or_default().to_owned();
                if !families.insert(family.clone()) {
                    return Err(format!("`{family}` is declared twice:\n{text}").into());
                }
                let kind = lines
                    .next()
                    .and_then(|next| next.strip_prefix(&format!("# TYPE {family} ")))
                    .ok_or_else(|| format!("no TYPE right after the HELP of `{family}`"))?;
                open = Some((family, kind == "histogram"));
                continue;
            }
            let (head, value) = line
                .rsplit_once(' ')
                .ok_or_else(|| format!("not a sample: `{line}`"))?;
            let (name, labels) = match head.split_once('{') {
                Some((name, rest)) => (
                    name,
                    rest.strip_suffix('}')
                        .ok_or_else(|| format!("unclosed labels: `{line}`"))?,
                ),
                None => (head, ""),
            };
            let in_block = open.as_ref().is_some_and(|(family, histogram)| {
                if *histogram {
                    ["_bucket", "_sum", "_count"]
                        .iter()
                        .any(|suffix| name.strip_suffix(suffix) == Some(family.as_str()))
                } else {
                    name == family
                }
            });
            if !in_block {
                return Err(format!("`{line}` is outside the block of its family:\n{text}").into());
            }
            // No label value of the proxy holds a comma or a quote.
            let mut pairs = Vec::new();
            for label in labels.split(',').filter(|label| !label.is_empty()) {
                let (key, quoted) = label
                    .split_once('=')
                    .ok_or_else(|| format!("bad label in `{line}`"))?;
                pairs.push((key, quoted.trim_matches('"')));
            }
            if samples
                .insert(series(name, &pairs), value.to_owned())
                .is_some()
            {
                return Err(format!("the series of `{line}` appears twice:\n{text}").into());
            }
        }
        Ok(Self {
            text,
            families,
            samples,
        })
    }

    /// The value of the integer sample `name{labels}`.
    fn value(&self, name: &str, labels: &[(&str, &str)]) -> TestResult<u64> {
        let found = self
            .samples
            .get(&series(name, labels))
            .ok_or_else(|| format!("no sample {name} {labels:?} in:\n{}", self.text))?;
        Ok(found
            .parse()
            .map_err(|error| format!("{name} {labels:?} is `{found}`: {error}"))?)
    }

    /// The pools that have counted a request as `outcome`, each with how many.
    fn counted_as(&self, outcome: Outcome) -> Vec<(String, String)> {
        let wanted = ("outcome".to_owned(), outcome.label().to_owned());
        self.samples
            .iter()
            .filter(|((name, labels), value)| {
                name == REQUESTS && labels.contains(&wanted) && *value != "0"
            })
            .filter_map(|((_, labels), value)| {
                let (_, pool) = labels.iter().find(|(key, _)| key == "pool")?;
                Some((pool.clone(), value.clone()))
            })
            .collect()
    }

    /// Whether any sample carries the label `key="value"`.
    fn has_label(&self, key: &str, value: &str) -> bool {
        self.samples.keys().any(|(_, labels)| {
            labels
                .iter()
                .any(|(name, found)| name == key && found == value)
        })
    }

    /// The label sets of every sample called `name`.
    fn label_sets(&self, name: &str) -> Vec<Vec<(String, String)>> {
        self.samples
            .keys()
            .filter(|(sample, _)| sample == name)
            .map(|(_, labels)| labels.clone())
            .collect()
    }
}

/// The proxy under test, which has an admin listener.
struct Proxy {
    handle: ProxyHandle,
    admin: SocketAddr,
}

impl Proxy {
    /// Starts the proxy on `text`, a configuration without `admin_addr`.
    async fn start(text: &str) -> TestResult<Self> {
        Self::serving(Server::bind(parse(text)?).await?)
    }

    /// Serves `server`, which was bound on a configuration from [`parse`].
    fn serving(server: Server) -> TestResult<Self> {
        let handle = serve_proxy(server);
        let admin = handle.admin_addr().ok_or("admin listener not bound")?;
        Ok(Self { handle, admin })
    }

    /// Applies the configuration `text`, as a reload of the file would.
    fn reload(&self, text: &str) -> TestResult {
        self.handle.reload(&with_admin(text))
    }

    /// `GET /metrics` on a connection of its own, parsed.
    async fn scrape(&self) -> TestResult<Scrape> {
        let mut client = RawClient::connect(self.admin).await?;
        client
            .send(&RawClient::request(
                "GET",
                "/metrics",
                &[("host", "t")],
                None,
            ))
            .await?;
        let head = client.read_head().await?;
        assert_eq!(head.status, 200, "GET /metrics");
        assert_eq!(head.header("content-type"), Some(CONTENT_TYPE));
        let body = client.read_body_content_length(&head).await?;
        Scrape::parse(String::from_utf8(body)?)
    }

    /// Scrapes until `done` holds of a scrape, which is returned.
    async fn scrape_until(&self, what: &str, done: impl Fn(&Scrape) -> bool) -> TestResult<Scrape> {
        let scraping = async {
            loop {
                let scrape = self.scrape().await?;
                if done(&scrape) {
                    return TestResult::Ok(scrape);
                }
                tokio::task::yield_now().await;
            }
        };
        timeout(IO_TIMEOUT, scraping)
            .await
            .map_err(|_late| format!("no scrape ever showed {what}"))?
    }

    /// The status of `method path` on the admin listener, on a connection of its own.
    async fn admin_status(&self, method: &str, path: &str) -> TestResult<u16> {
        let mut client = RawClient::connect(self.admin).await?;
        client
            .send(&RawClient::request(method, path, &[("host", "t")], None))
            .await?;
        // The body stays unread: a response to HEAD announces one that never comes.
        Ok(client.read_head().await?.status)
    }
}

/// `text`, a configuration without `admin_addr`, with an admin listener on a free port.
fn with_admin(text: &str) -> String {
    format!("admin_addr = \"127.0.0.1:0\"\n{text}")
}

fn parse(text: &str) -> TestResult<Config> {
    Ok(Config::parse(with_admin(text), &|_name: &str| None)?)
}

/// An engine whose connections all run `gated_stream` on the one `gate`.
///
/// One `notify_one` of the gate releases one connection, also if it is not waiting yet.
fn gated_engine(gate: &Arc<Notify>) -> Mock {
    let gate = Arc::clone(gate);
    Mock::start(move |_| gated_stream(Arc::clone(&gate)))
}

/// Opens a stream for `model` and reads it up to the gate of its engine.
async fn open_stream(proxy: &Proxy, model: &str) -> TestResult<RawClient> {
    let mut client = send_stream(&proxy.handle, model).await?;
    started(&mut client).await?;
    Ok(client)
}

const UNARY: &str = r#"{"model":"m"}"#;
const STREAMING: &str = r#"{"model":"m","stream":true}"#;

/// A chat request with the JSON `body`.
fn chat(body: &str) -> Vec<u8> {
    RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p"), ("content-type", "application/json")],
        Some(body.as_bytes()),
    )
}

/// Sends `request` on a new connection, leaving the response unread.
async fn sending(proxy: &Proxy, request: &[u8]) -> io::Result<RawClient> {
    client_sending(&proxy.handle, request).await
}

/// The status of the `content-length`-framed response to `request`.
async fn status_of(proxy: &Proxy, request: &[u8]) -> TestResult<u16> {
    Ok(exchange(&proxy.handle, request).await?.0.status)
}

/// One pool, `main`, also the default, in front of `engine`.
fn main_pool(engine: SocketAddr) -> ConfigBuilder {
    ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &["m"], &[engine])
}

/// An engine that reads each request and never answers it.
fn silent_engine() -> Mock {
    Mock::start(|_| read_then(vec![Step::Hold]))
}

/// One scenario of a test that runs several in turn.
type Scenario = Pin<Box<dyn Future<Output = TestResult>>>;
