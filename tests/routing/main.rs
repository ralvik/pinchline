//! Integration tests of the routing rules.
//!
//! An in-process proxy on port 0 in front of several scriptable mock engines, one per pool,
//! and a raw client, all on one current-thread runtime. Every case is judged from outside: the
//! status and body the client gets, and whether (and what) a mock engine saw. Time is never
//! paused and nothing sleeps.
//!
//! The path table is written against what `http` and hyper really deliver to the proxy: a
//! target they refuse themselves never reaches the rules and is not part of the table.

mod body_probe;
#[path = "../common/mod.rs"]
mod common;
mod large_bodies;
mod model_routing;
mod path_rules;

use common::{
    ConfigBuilder, Mock, ProxyHandle, RawClient, Step, TestResult, error_body, exchange, read_then,
    start_proxy,
};
use pinchline::reply;

const MIB: usize = 1024 * 1024;
const BODY_ALPHA: &[u8] = br#"{"model":"alpha","messages":[{"role":"user","content":"hi"}]}"#;

/// A mock engine that reads the request and answers `200` with its own `name` as the body.
fn named(name: &'static str) -> Mock {
    Mock::start(move |_| read_then(Step::response(200, &[], name.as_bytes())))
}

fn get(target: &str) -> Vec<u8> {
    RawClient::request("GET", target, &[("host", "p")], None)
}

/// A `POST` to the chat endpoint with one `Content-Type` line per element of `content_types`.
fn post(content_types: &[&str], body: &[u8]) -> Vec<u8> {
    let mut headers = vec![("host", "p")];
    headers.extend(content_types.iter().map(|value| ("content-type", *value)));
    RawClient::request("POST", "/v1/chat/completions", &headers, Some(body))
}

fn json_post(body: &[u8]) -> Vec<u8> {
    post(&["application/json"], body)
}

/// Three pools: `alpha` (model `alpha`), `beta` (models `beta` and `org/beta:7b`) and `rest`, which
/// is the default pool when `with_default` is set. Only the default pool may have an empty model
/// list, so without it `rest` serves the model `rest-model`.
struct Fleet {
    alpha: Mock,
    beta: Mock,
    rest: Mock,
    proxy: ProxyHandle,
}

impl Fleet {
    async fn start(with_default: bool) -> Self {
        Self::start_with(with_default, ConfigBuilder::new()).await
    }

    async fn start_with(with_default: bool, base: ConfigBuilder) -> Self {
        let alpha = named("alpha");
        let beta = named("beta");
        let rest = named("rest");
        let mut builder = base
            .pool("alpha", &["alpha"], &[alpha.addr()])
            .pool("beta", &["beta", "org/beta:7b"], &[beta.addr()])
            .pool(
                "rest",
                if with_default { &[] } else { &["rest-model"] },
                &[rest.addr()],
            );
        if with_default {
            builder = builder.default_pool("rest");
        }
        let proxy = start_proxy(&builder.build()).await;
        Self {
            alpha,
            beta,
            rest,
            proxy,
        }
    }

    /// Connections seen by `alpha`, `beta` and `rest`.
    fn hits(&self) -> [usize; 3] {
        [
            self.alpha.connections().len(),
            self.beta.connections().len(),
            self.rest.connections().len(),
        ]
    }

    /// Asserts that `body` posted with `content_types` reaches exactly `expected`, byte for byte.
    async fn assert_routed(
        &self,
        content_types: &[&str],
        body: &[u8],
        expected: &str,
        what: &str,
    ) -> TestResult {
        self.assert_request_routed(&post(content_types, body), body, expected, what)
            .await
    }

    /// Asserts that the ready-made `request` reaches exactly `expected`, which receives
    /// `forwarded` as its body.
    async fn assert_request_routed(
        &self,
        request: &[u8],
        forwarded: &[u8],
        expected: &str,
        what: &str,
    ) -> TestResult {
        let before = self.hits();
        let (head, answer) = exchange(&self.proxy, request).await?;
        assert_eq!(head.status, 200, "{what}: status");
        assert_eq!(answer, expected.as_bytes(), "{what}: answered by");
        let (name, received) = self.sole_recipient_since(before)?;
        assert_eq!(name, expected, "{what}: recipient");
        assert_eq!(
            received, forwarded,
            "{what}: the body must be forwarded intact"
        );
        Ok(())
    }

    /// The one mock that gained a connection since `before`, and the body it received.
    fn sole_recipient_since(&self, before: [usize; 3]) -> TestResult<(&'static str, Vec<u8>)> {
        let after = self.hits();
        let names = ["alpha", "beta", "rest"];
        let mocks = [&self.alpha, &self.beta, &self.rest];
        let grown: Vec<usize> = (0..3).filter(|i| after[*i] > before[*i]).collect();
        let [idx] = grown[..] else {
            return Err(format!("expected one recipient, hits {before:?} -> {after:?}").into());
        };
        if after[idx] != before[idx] + 1 {
            return Err("the recipient saw more than one new connection".into());
        }
        let record = &mocks[idx].connections()[before[idx]];
        Ok((names[idx], record.request_body.clone()))
    }

    /// Asserts a proxy-generated refusal and that no mock saw anything new.
    async fn assert_refused(&self, request: &[u8], error: reply::Error, what: &str) -> TestResult {
        let before = self.hits();
        let (head, body) = exchange(&self.proxy, request).await?;
        assert_eq!(head.status, error.status().as_u16(), "{what}: status");
        assert_eq!(body, error_body(error), "{what}: body");
        assert_eq!(self.hits(), before, "{what}: no engine may see the request");
        Ok(())
    }
}
