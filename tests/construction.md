# Construction contract

The configuration types are `#[non_exhaustive]`: downstream crates cannot build
them with a struct literal. The validated name types (`PoolName`, `ModelName`,
`Upstream`) are built only through `FromStr`, which can fail, and never through
an infallible conversion. Each `compile_fail` block below is otherwise valid, so
it fails only because of the rule it names. (rustdoc checks the error code only
on nightly; on stable the positive control is what proves the names are right.)

Positive control: the crate path, the field names and the fallible
constructors are right.

```rust
use pinchline::config::{Config, ModelName, ParseError, PoolName, Upstream};

let text = "listen_addr = \"127.0.0.1:8000\"\n[pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";
let cfg = Config::parse(text, &|_: &str| None).unwrap();
let pool = cfg.pools.values().next().unwrap();
let _ = (cfg.listen_addr, cfg.admin_addr, &cfg.default_pool, &cfg.allowed_path_prefixes);
let _ = (cfg.timeouts.connect, cfg.timeouts.drain, cfg.limits.max_connections);
let _ = (cfg.health_interval, cfg.health_timeout, &cfg.warnings);
let _ = (&pool.models, &pool.upstreams, pool.max_in_flight, pool.max_queue_depth);
let _ = (pool.queue_timeout, &pool.health);

let upstream = "http://127.0.0.1:8001".parse::<Upstream>().unwrap();
let _ = (upstream.identity(), upstream.host(), upstream.port());
let _: PoolName = "chat".parse().unwrap();
let _: ModelName = "m".parse().unwrap();
let _: Result<PoolName, ParseError> = "Not A Pool".parse();
```

`Config` cannot be built with a struct literal.

```compile_fail,E0639
# let text = "listen_addr = \"127.0.0.1:8000\"\n[pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";
# let cfg = pinchline::config::Config::parse(text, &|_: &str| None).unwrap();
let _ = pinchline::config::Config {
    listen_addr: cfg.listen_addr,
    admin_addr: None,
    default_pool: None,
    allowed_path_prefixes: vec!["/v1/".to_owned()],
    pools: cfg.pools.clone(),
    timeouts: cfg.timeouts,
    limits: cfg.limits,
    health_interval: cfg.health_interval,
    health_timeout: cfg.health_timeout,
    warnings: Vec::new(),
};
```

`Pool` cannot be built with a struct literal.

```compile_fail,E0639
# let text = "listen_addr = \"127.0.0.1:8000\"\n[pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";
# let cfg = pinchline::config::Config::parse(text, &|_: &str| None).unwrap();
# let pool = cfg.pools.values().next().unwrap().clone();
let _ = pinchline::config::Pool {
    models: vec!["m".parse::<pinchline::config::ModelName>().unwrap()],
    upstreams: pool.upstreams.clone(),
    max_in_flight: 4,
    max_queue_depth: 0,
    queue_timeout: pool.queue_timeout,
    health: pool.health.clone(),
};
```

`Upstream` cannot be built with a struct literal, so its identity always
matches its host and port. (Its fields are private, so the literal fails with
E0451, private field in a struct literal.)

```compile_fail,E0451
# let upstream = "http://127.0.0.1:8001".parse::<pinchline::config::Upstream>().unwrap();
let _ = pinchline::config::Upstream {
    identity: upstream.identity().clone(),
    host: upstream.host().clone(),
    port: 9,
};
```

The fields of `Upstream` are private, so identity, host and port cannot drift
apart after parsing: they are neither assignable nor readable directly. The
accessors in the positive control above are the only way in.

```compile_fail,E0616
let mut upstream = "http://h:80".parse::<pinchline::config::Upstream>().unwrap();
upstream.identity = "other:1".parse::<pinchline::config::Upstream>().unwrap().identity().clone();
```

```compile_fail,E0616
let mut upstream = "http://h:80".parse::<pinchline::config::Upstream>().unwrap();
upstream.host = "http://other:80".parse::<pinchline::config::Upstream>().unwrap().host().clone();
```

`HostName` is never built infallibly outside the crate.

```compile_fail,E0277
let _ = pinchline::config::HostName::from("example.com");
```

```compile_fail,E0277
let _ = pinchline::config::HostName::from(String::from("example.com"));
```

```compile_fail,E0616
let mut upstream = "http://h:80".parse::<pinchline::config::Upstream>().unwrap();
upstream.port = 9;
```

```compile_fail,E0616
let upstream = "http://h:80".parse::<pinchline::config::Upstream>().unwrap();
let _ = upstream.identity;
```

```compile_fail,E0616
let upstream = "http://h:80".parse::<pinchline::config::Upstream>().unwrap();
let _ = upstream.host;
```

```compile_fail,E0616
let upstream = "http://h:80".parse::<pinchline::config::Upstream>().unwrap();
let _ = upstream.port;
```

`Timeouts` cannot be built with a struct literal.

```compile_fail,E0639
# let text = "listen_addr = \"127.0.0.1:8000\"\n[pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";
# let cfg = pinchline::config::Config::parse(text, &|_: &str| None).unwrap();
let t = cfg.timeouts;
let _ = pinchline::config::Timeouts {
    connect: t.connect,
    ttft: t.ttft,
    inter_token_idle: t.inter_token_idle,
    request_total: t.request_total,
    client_write_stall: t.client_write_stall,
    client_idle: t.client_idle,
    request_body: t.request_body,
    drain: t.drain,
};
```

`Limits` cannot be built with a struct literal.

```compile_fail,E0639
# let text = "listen_addr = \"127.0.0.1:8000\"\n[pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";
# let cfg = pinchline::config::Config::parse(text, &|_: &str| None).unwrap();
let l = cfg.limits;
let _ = pinchline::config::Limits {
    max_connections: 10,
    max_header_bytes: l.max_header_bytes,
    max_body_bytes: l.max_body_bytes,
    global_body_budget_bytes: l.global_body_budget_bytes,
};
```

There is no infallible conversion into `PoolName`: a name that breaks the
`[a-z0-9_-]{1,32}` rule must be reported, not accepted.

```compile_fail,E0277
let _: pinchline::config::PoolName = "x".into();
```

```compile_fail,E0277
let _: pinchline::config::PoolName = String::from("x").into();
```

There is no infallible conversion into `ModelName`: an empty model name must be
reported, not accepted.

```compile_fail,E0277
let _: pinchline::config::ModelName = "x".into();
```

```compile_fail,E0277
let _: pinchline::config::ModelName = String::from("x").into();
```

There is no infallible conversion into `Upstream`: an origin that is not a
plain `http://host[:port]` must be reported, not accepted.

```compile_fail,E0277
let _: pinchline::config::Upstream = "http://127.0.0.1:8001".into();
```

```compile_fail,E0277
let _: pinchline::config::Upstream = String::from("http://127.0.0.1:8001").into();
```
