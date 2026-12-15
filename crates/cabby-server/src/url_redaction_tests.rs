//! No part of a password in error texts, log values or `Debug` output derived
//! from the URLs of the templates below (D-080, D-093): Redis, NATS and HTTP
//! URLs, apart from the cases D-093 lists as still shown, and the Postgres URLs
//! of these templates only (other Postgres URLs are not covered here). NATS
//! URLs include tokens, and embedded NATS service addresses (D-217).

use cabby_core::nats::NatsConfig;
use cabby_core::utils::redact_refused_listed_url;

use crate::http_client::Origin;
use crate::redis::url as redis_url;
use crate::redis::{RedisConfig, pubsub_start_message};

/// Distinctive passwords with the characters that end or split a URL, or
/// that a URL must escape.
const PASSWORDS: &[&str] = &[
    "Qx7mZp9Lw",
    "Qx7m@Zp9Lw",
    "Qx7m@Zp9@Lw",
    "Qx7m:Zp9Lw",
    "Qx7m/Zp9Lw",
    "Qx7m?Zp9Lw",
    "Qx7m#Zp9Lw",
    "Qx7m%Zp9Lw",
    "Qx7m%zzLw",
    "Qx7m%41Zp9",
    "Qx7m Zp9 Lw",
    "Qx7m\u{e9}\u{6f22}Zp9Lw",
    "Qx7m,Zp9Lw",
    "Qx7m,Zp9L,wK4j",
    "Qx7m[Zp9Lw",
    "Qx7m]Zp9Lw",
    "[Qx7mZp9Lw",
    "Qx7m://Zp9Lw",
    "Qx7m\"Zp9\\Lw",
    "Qx7m&Zp9=Lw",
    "4821,Qx7mZp",
    "4821,Qx7m,Zp9L",
    "4821#Qx7mZp",
    "4821?Qx7mZp",
    "4821/Qx7mZp",
    "4821/6@Qx7m",
    "4821]Qx7mZp",
    "4821,[Qx7m:Zp9L",
    "482199#Qx7mZp",
    "4821,Qx7mZp:x,y",
    "4821,Qx7mZp/x/y",
    "4821,Qx7mZp9L%zz",
    "4821,Qx7m://Zp9L",
    "4821,Qx7mZp?ab=Zp9L,y",
    "Qx7m@Zp9L,wK4j",
    "Qx7m,Zp9L@wK4j",
    "Qx7m@Zp9L,wK4j@Rt5v",
    "Qx7m@Zp9L,wK:4j/Rt5v",
    "Qx7m:Zp9L@wK4j,Rt5v@Yh2n",
    "4821,Qx7m/Zp9L@wK4j,Rt5v",
];

/// The kind of a URL: which code paths read it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Redis,
    Nats,
    Http,
    Postgres,
}

/// URL shapes; `{p}` is the password.
const TEMPLATES: &[(Kind, &str)] = &[
    // Redis, also as Sentinel lists.
    (Kind::Redis, "redis://:{p}@host"),
    (Kind::Redis, "redis://alice:{p}@host"),
    (Kind::Redis, "redis://alice:{p}@host:6379/1"),
    (Kind::Redis, "rediss://alice:{p}@host"),
    (Kind::Redis, "rediss://:{p}@host:6380?skip_verify=true"),
    (Kind::Redis, "valkey://alice:{p}@host"),
    (Kind::Redis, "redis://alice:{p}@host:bad"),
    (Kind::Redis, "redis://alice:{p}@host:65536x/0"),
    (Kind::Redis, "redis://alice:{p}@[::1]:6379"),
    (Kind::Redis, "redis://alice:{p}@[::1]:bad"),
    (Kind::Redis, "redis://alice:{p}@[::1"),
    (Kind::Redis, "redis://alice:{p}@host/x"),
    (Kind::Redis, "redis://alice:{p}@host/1/2"),
    (Kind::Redis, "redis://alice:{p}@host?db=x"),
    (Kind::Redis, "redis://alice:{p}@host?dial_timeout=bogus"),
    (Kind::Redis, "redis://alice:{p}@host/%zz"),
    (Kind::Redis, "redis://alice:{p}@ho\nst"),
    (Kind::Redis, "unix://alice:{p}@/tmp/redis.sock"),
    (Kind::Redis, "alice:{p}@host"),
    (Kind::Redis, "alice:{p}@host:6379"),
    (Kind::Redis, ":{p}@host"),
    (Kind::Redis, "{p}@h1:26379"),
    (Kind::Redis, "bogus://alice:{p}@host"),
    (Kind::Redis, "redis://alice:{p}@h1:26379,redis://alice:{p}@h2:26379"),
    (Kind::Redis, "h1:26379,alice:{p}@h2:26379"),
    (Kind::Redis, "redis://h1:26379,redis://:{p}@h2:26379"),
    (Kind::Redis, "redis://:{p}@h1:26379,h2:26379"),
    (Kind::Redis, "redis://alice:{p}@h1:26379,alice:{p}@h2:26379"),
    (Kind::Redis, "redis://h1:26379,redis://alice:{p}@h2:26379,redis://h3:26379"),
    // NATS, also as embedded NATS service addresses.
    (Kind::Nats, "nats://{p}@host:4222"),
    (Kind::Nats, "nats://{p}@0.0.0.0:4222"),
    (Kind::Nats, "nats://alice:{p}@127.0.0.1:4222"),
    (Kind::Nats, "nats://alice:{p}@host:4222"),
    (Kind::Nats, "tls://alice:{p}@host:4222"),
    (Kind::Nats, "ws://alice:{p}@host:8080"),
    (Kind::Nats, "nats://alice:{p}@host:bad"),
    (Kind::Nats, "nats://alice:{p}@[::1]:4222"),
    (Kind::Nats, "nats://alice:{p}@[::1"),
    (Kind::Nats, "alice:{p}@host:4222"),
    (Kind::Nats, "{p}@host:4222"),
    (Kind::Nats, "bogus://alice:{p}@host"),
    (Kind::Nats, "nats://h1:4222,nats://alice:{p}@h2:4222"),
    (Kind::Nats, "nats://alice:{p}@h1:4222, nats://alice:{p}@h2:4222"),
    (Kind::Nats, "nats://alice:{p}@h1:4222, alice:{p}@h2:4222"),
    (Kind::Nats, "nats://h1:4222, nats://alice:{p}@h2:4222, nats://h3:4222"),
    // HTTP (RPC and broadcasts).
    (Kind::Http, "http://alice:{p}@host:3000/rpc"),
    (Kind::Http, "https://:{p}@host/rpc?x=1"),
    (Kind::Http, "http://alice:{p}@host:bad/rpc"),
    (Kind::Http, "http://alice:{p}@[::1]:3000/rpc"),
    (Kind::Http, "http://alice:{p}@[::1/rpc"),
    (Kind::Http, "alice:{p}@host:3000/rpc"),
    (Kind::Http, "{p}@host:3000/rpc"),
    (Kind::Http, "ftp://alice:{p}@host"),
    // Postgres.
    (Kind::Postgres, "postgres://alice:{p}@db:5432/app"),
    (Kind::Postgres, "postgresql://alice:{p}@db/app?sslmode=bogus"),
    (Kind::Postgres, "postgres://alice:{p}@db:bad/app"),
    (Kind::Postgres, "postgres://alice:{p}@[::1]:5432/app"),
    (Kind::Postgres, "postgres://alice:{p}@[::1/app"),
    (Kind::Postgres, "postgres://db/app?user=alice&password={p}"),
    (Kind::Postgres, "alice:{p}@db/app"),
    (Kind::Postgres, "mysql://alice:{p}@db/app"),
    (Kind::Postgres, "host=db user=alice password={p} dbname=app"),
    (Kind::Postgres, "host=db password='{p}' dbname=app"),
];

/// What a password must not leave in a text: any 4 or more consecutive characters of it.
fn pieces(password: &str) -> Vec<String> {
    let chars: Vec<char> = password.chars().collect();
    let mut out = Vec::new();
    for start in 0..chars.len() {
        for end in start + 4..=chars.len() {
            out.push(chars[start..end].iter().collect());
        }
    }
    out
}

/// Every text Cabby makes from `raw`: errors, log values and `Debug` output.
fn texts(kind: Kind, raw: &str) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    let schemes: &[&str] = match kind {
        Kind::Redis => &redis_url::SCHEMES,
        Kind::Nats => &cabby_core::nats::SERVER_SCHEMES,
        Kind::Http => &crate::http_client::SCHEMES,
        Kind::Postgres => &[],
    };
    if kind != Kind::Postgres {
        out.push(("redact_refused_url", redact_refused_listed_url(raw, schemes)));
    }
    match kind {
        Kind::Redis => {
            if let Err(e) = redis_url::parse(raw) {
                out.push(("redis url parse", e));
            }
            if let Err(e) = redis_url::parse_rueidis(raw) {
                out.push(("redis parse_rueidis", e));
            }
            for (url, sentinels) in [(raw, ""), ("mymaster", raw)] {
                let mut c = RedisConfig::new();
                c.url = url.to_owned();
                c.sentinels = sentinels.to_owned();
                match c.to_client_options() {
                    Err(e) => out.push(("redis config", e.to_string())),
                    Ok(_) => out.push(("redis start log", pubsub_start_message("Starting Redis pub/sub", &c))),
                }
            }
        }
        Kind::Nats => {
            if let Err(e) = cabby_core::nats::client::server_addrs(raw) {
                out.push(("nats servers", e.to_string()));
            }
            let nats = NatsConfig { servers: raw.to_owned(), ..NatsConfig::new() };
            out.push(("nats start log", nats.filtered_servers()));
            out.push(("nats config debug", format!("{nats:?}")));
            out.push(("nats credentials debug", format!("{:?}", cabby_core::nats::client::url_credentials(raw))));
            out.extend(enats_texts(raw));
        }
        Kind::Http => match Origin::parse(raw) {
            Err(e) => out.push(("http origin", e)),
            Ok(o) => {
                out.push(("http origin raw", o.raw().to_owned()));
                out.push(("http origin url", o.url("connect")));
                out.push(("http origin debug", format!("{o:?}")));
                out.push(("rpc start log", crate::rpc::logged_host(raw)));
            }
        },
        Kind::Postgres => match crate::postgres::connect::parse(raw) {
            Err(e) => out.push(("postgres", e)),
            Ok((_, config)) => out.push(("postgres description", crate::postgres::connect::describe(&config))),
        },
    }
    out
}

/// The texts embedded NATS makes from its service address `raw` (D-217):
/// the started line, the server name, its description, errors and `Debug`
/// output (of its configuration, also within the server's, with `raw` as
/// its cluster and gateway addresses, a route and a gateway too). The
/// configuration file the server reads is no text: it is private (`0600`),
/// and holds the credentials it requires.
fn enats_texts(raw: &str) -> Vec<(&'static str, String)> {
    let enats = crate::enats::Config {
        service_addr: raw.to_owned(),
        cluster_addr: raw.to_owned(),
        cluster_name: "c1".into(),
        gateway_addr: raw.to_owned(),
        gateway_advertise: raw.to_owned(),
        routes: vec![raw.to_owned()],
        gateways: vec![raw.to_owned()],
        ..crate::enats::Config::new()
    };
    let service = crate::enats::Service::new(&enats);
    // `server_name()` appends a random 3-character suffix that can coincide with
    // a 3-character password slice followed by `,` in `description()`. Replace
    // only that suffix so the redacted address prefix is still checked.
    let server_name = service.server_name();
    let stable_name = match server_name.rsplit_once('-') {
        Some((prefix, suffix)) if suffix.len() == 3 => format!("{prefix}-___"),
        _ => server_name.clone(),
    };
    let description = service.description().replace(&server_name, &stable_name);
    let mut config = crate::config::Config::new();
    config.nats.servers = raw.to_owned();
    config.embedded_nats = enats.clone();
    let mut out = vec![
        ("enats started log", crate::enats::started_message(raw)),
        ("enats server name", stable_name),
        ("enats description", description),
        ("enats config debug", format!("{enats:?}")),
        ("config debug", format!("{config:?}")),
    ];
    if let Err(e) = crate::enats::parse_host_port(raw) {
        out.push(("enats address", e.to_string()));
    }
    if let Err(e) = service.server_config() {
        out.push(("enats server config", e.to_string()));
    }
    out
}

/// Pins D-093 (and D-080) for odd URLs: no text made from a URL contains 4 or
/// more consecutive characters of its password.
#[test]
fn deviation_d093_no_part_of_a_password_in_url_texts() {
    let mut leaks = Vec::new();
    for (kind, template) in TEMPLATES {
        for password in PASSWORDS {
            let raw = template.replace("{p}", password);
            let pieces = pieces(password);
            for (what, text) in texts(*kind, &raw) {
                if let Some(piece) = pieces.iter().find(|p| text.contains(p.as_str())) {
                    leaks.push(format!("{what}: {raw:?} -> {text:?} (contains {piece:?})"));
                }
            }
        }
    }
    assert!(leaks.is_empty(), "{} texts contain part of a password:\n{}", leaks.len(), leaks.join("\n"));
}

fn redis_start_log(url: &str, sentinels: &str) -> Result<String, String> {
    let mut c = RedisConfig::new();
    c.url = url.to_owned();
    c.sentinels = sentinels.to_owned();
    c.to_client_options().map(|_| pubsub_start_message("Starting Redis pub/sub", &c)).map_err(|e| e.to_string())
}

/// Pins D-093: the texts of URLs that may hold part of a password (a `#`, `?`
/// or `/` in it after a part that reads as a port, or a comma in it).
#[test]
fn deviation_d093_texts_of_urls_that_may_hold_part_of_a_password() {
    // Redis: the hosts of such URLs are `***` in the start log; other hosts are shown.
    assert_eq!(Ok("Starting Redis pub/sub: ***".to_owned()), redis_start_log("redis://alice:4821#s3cret@host", ""));
    assert_eq!(
        Ok("Starting Redis pub/sub (sentinels): [*** s1:26379 s2:26379]".to_owned()),
        redis_start_log("mymaster", "redis://:4821,s3cret@s1:26379,redis://s2:26379")
    );
    // An `@` and a comma in a password: the URL before the one without a scheme
    // is hidden too.
    assert_eq!(
        Ok("Starting Redis pub/sub (sentinels): [*** s1:26379 s2:26379]".to_owned()),
        redis_start_log("mymaster", "redis://:48@21,s3cret@s1:26379,redis://s2:26379")
    );
    assert_eq!(
        Ok("Starting Redis pub/sub (cluster): [h1:6379 h2:6379]".to_owned()),
        redis_start_log("redis://:pw@h1,redis://:pw@h2", "")
    );
    assert_eq!(
        Err("invalid port in Redis address".to_owned()),
        redis_start_log("redis://alice:482199#s3cret@host", "")
    );
    assert_eq!(
        Err("invalid port in Redis address \"host:99999\"".to_owned()),
        redis_start_log("redis://alice:s3cret@host:99999", "")
    );
    assert_eq!(
        Err("parse \"host:bad\": invalid port after host".to_owned()),
        redis_start_log("redis://alice:4821,s3cr://et@host:bad", "")
    );
    assert_eq!(
        Err("parse \"***\": invalid port after host".to_owned()),
        redis_start_log("redis://h1:6379,redis://alice:s3cret,ZQX@host", "")
    );

    // HTTP: the URL as error texts show it, in `Debug` and error texts too.
    let origin = Origin::parse("http://alice:4821/s3cret@host:3000/rpc").unwrap();
    assert_eq!("http://host:3000/rpc", origin.raw());
    assert_eq!("http://host:3000/rpc/connect", origin.url("connect"));
    assert!(!format!("{origin:?}").contains("s3cret") && !format!("{origin:?}").contains("4821"));
    let origin = Origin::parse("http://alice:s3cret@host:3000/rpc").unwrap();
    assert_eq!("http://host:3000/rpc/connect", origin.url("connect"));

    // RPC start log.
    assert_eq!("http://host:3000/rpc", crate::rpc::logged_host("http://alice:4821?s3cret@host:3000/rpc"));
    // An `@` after the host may end a password, wherever it is: a URL without
    // user info and with an `@` in a query value is shown from it too.
    assert_eq!("http://b", crate::rpc::logged_host("http://host:3000/rpc?x=a@b"));
    assert_eq!(
        "http://***:s***t@host:3000/rpc?x=***",
        crate::rpc::logged_host("http://alice:s3cret@host:3000/rpc?x=a@b")
    );
    assert_eq!("http://host:3000/rpc", crate::rpc::logged_host("http://host:3000/rpc"));
}

/// Pins D-093: lists whose URLs may share one password with an `@` and a comma
/// in it are hidden up to the last URL with an `@`, unless each URL has a
/// Redis scheme; a later URL whose scheme Redis does not use counts as one
/// without a scheme (it may be part of the password).
#[test]
fn deviation_d093_lists_that_may_share_a_password_are_hidden() {
    assert_eq!(
        Ok("Starting Redis pub/sub (sentinels): [*** h2:26379]".to_owned()),
        redis_start_log("mymaster", ":pw@h1:26379,:pw@h2:26379")
    );
    assert_eq!(
        Ok("Starting Redis pub/sub (cluster): [*** h2:6379]".to_owned()),
        redis_start_log("redis://:pw@h1,:pw@h2", "")
    );
    assert_eq!(
        Ok("Starting Redis pub/sub (sentinels): [h1:26379 h2:26379]".to_owned()),
        redis_start_log("mymaster", "redis://:pw@h1:26379,redis://:pw@h2:26379")
    );
    assert_eq!(
        Err("redis: invalid URL scheme".to_owned()),
        redis_start_log("redis://alice:Qx7m@Zp9L,ab://wK4j@host:6379", "")
    );
}

/// Pins D-093: an `@` after the host of a single Redis URL may end a password
/// with a `/`, `?` or `#` in it. The host is hidden unless every such `@` is in
/// the value of `client_name` or `master_set`, the keys whose values may hold
/// one (`?client_name=a@b`); the URL connects as given either way.
#[test]
fn deviation_d093_an_at_after_the_host_hides_it_unless_in_a_query_value() {
    let url = "redis://u:s3cret@host/0?client_name=a@b";
    let mut c = RedisConfig::new();
    c.url = url.to_owned();
    let options = c.to_client_options().unwrap();
    assert_eq!(vec!["host:6379".to_owned()], options.init_address);
    assert_eq!("s3cret", options.password);
    assert_eq!("a@b", redis_url::parse_rueidis(url).unwrap().client_name);
    assert_eq!(Ok("Starting Redis pub/sub: host:6379".to_owned()), redis_start_log(url, ""));

    for url in [
        "redis://:Qx7m@Zp9L?wK4j@host",
        "redis://:Qx7m@Zp9L#wK4j@host",
        "redis://:Qx7m@Zp9L?a=wK4j@host",
        "redis://:Qx7m@Zp9L?db=0&wK4j@host",
        "unix://alice:4821/wK4j@/tmp/redis.sock",
    ] {
        assert_eq!(Ok("Starting Redis pub/sub: ***".to_owned()), redis_start_log(url, ""), "{url}");
    }
    assert_eq!(Err("redis: invalid database number".to_owned()), redis_start_log("redis://:Qx7m@Zp9L/wK4j@host", ""));
    // A hidden host does not change how the URL connects.
    let mut c = RedisConfig::new();
    c.url = "redis://:Qx7m@Zp9L?a=wK4j@host".to_owned();
    assert_eq!(vec!["Zp9L:6379".to_owned()], c.to_client_options().unwrap().init_address);
    // A password with `?client_name=` or `?master_set=` and then an `@` reads
    // as such a value: what follows the `?` and comes before that `@` (here
    // `Zp9L`) is shown as the host.
    assert_eq!(
        Ok("Starting Redis pub/sub: Zp9L:6379".to_owned()),
        redis_start_log("redis://:Qx7m@Zp9L?client_name=wK4j@host", "")
    );
}

/// Pins D-093: an HTTP URL (`--rpc_host`, the HTTP broadcaster) with an `@`
/// after its authority other than in a query value is shown from its last `@`
/// in errors, `Debug` output and the RPC start log; an `@` in a query value
/// leaves it as it is. A URL with an `@` and no HTTP scheme, and a `host:port`
/// with an `@`, are logged from their last `@`.
#[test]
fn deviation_d093_http_urls_with_an_at_after_the_host() {
    for raw in ["http://alice:Qx7m@Zp9L/wK4j@host:3000/rpc", "http://alice:Qx7m@Zp9L?wK4j@host:3000/rpc"] {
        let origin = Origin::parse(raw).unwrap();
        assert_eq!("http://host:3000/rpc", origin.raw(), "{raw}");
        assert!(!format!("{origin:?}").contains("Zp9L"), "{raw}");
        assert_eq!("http://host:3000/rpc", crate::rpc::logged_host(raw), "{raw}");
    }
    assert_eq!(
        Err(r#"parse "http://host/rpc": invalid port after host"#.to_owned()),
        Origin::parse("http://alice:Qx7m@Zp9L:bad/wK4j@host/rpc").map(|o| o.raw().to_owned())
    );
    // With user info, query values with an `@` may be part of a password:
    // texts show the key names only, and requests send the query as given.
    let origin = Origin::parse("http://alice:s3cret@host:3000/rpc?x=a@b&y=1").unwrap();
    assert_eq!("http://host:3000/rpc?x=***&y=***", origin.raw());
    assert_eq!("http://host:3000/rpc/connect?x=***&y=***", origin.url("connect"));
    let debug = format!("{origin:?}");
    assert!(debug.contains(r#"query: Some("x=***&y=***")"#) && !debug.contains("a@b"), "{debug}");
    assert_eq!("/rpc/connect?x=a@b&y=1", origin.target("connect"));
    let origin = Origin::parse("http://host:3000/rpc?x=1&y=2").unwrap();
    assert_eq!("http://host:3000/rpc?x=1&y=2", origin.raw());
    assert_eq!("http://host:3000/rpc/connect?x=1&y=2", origin.url("connect"));

    assert_eq!("host:3000/rpc", crate::rpc::logged_host("Qx7m://Zp9L@host:3000/rpc"));
    assert_eq!("host:50051", crate::rpc::logged_host("alice:Qx7m@host:50051"));
    assert_eq!("host:50051", crate::rpc::logged_host("host:50051"));
    assert_eq!("dns:///host:50051", crate::rpc::logged_host("dns:///host:50051"));
}

/// Pins D-093: the cases still shown, as they read as valid URLs. Each text is
/// what the URL-reading needs (its hosts, key names); under the
/// password-reading, the host shown is part of the password.
#[test]
fn deviation_d093_cases_still_shown() {
    // A list of two URLs, or one password `a@b,redis://c`.
    assert_eq!(
        Ok("Starting Redis pub/sub (cluster): [b:6379 host:6379]".to_owned()),
        redis_start_log("redis://:a@b,redis://c@host", "")
    );
    let nats = NatsConfig { servers: "nats://u:a@b,nats://c@host:4222".to_owned(), ..NatsConfig::new() };
    assert_eq!("nats://***:***@b, nats://***@host:4222", nats.filtered_servers());

    // A `client_name` with an `@`, or a password with `?client_name=` in it.
    assert_eq!(
        Ok("Starting Redis pub/sub: host:6379".to_owned()),
        redis_start_log("redis://u:s3cret@host/0?client_name=a@b", "")
    );
    assert_eq!(
        Ok("Starting Redis pub/sub: Zp9L:6379".to_owned()),
        redis_start_log("redis://:Qx7m@Zp9L?client_name=wK4j@host", "")
    );

    // An HTTP query value with an `@`, or a password with `/?a=` in it: the
    // host and the key names show.
    let raw = "http://alice:Qx7m@Zp9L/?a=wK4j@host:3000/rpc";
    let origin = Origin::parse(raw).unwrap();
    assert_eq!("http://Zp9L/?a=***", origin.raw());
    assert_eq!("http://Zp9L/connect?a=***", origin.url("connect"));
    assert_eq!("/connect?a=wK4j@host:3000/rpc", origin.target("connect"));
    assert_eq!("http://***:***@Zp9L/?a=***", crate::rpc::logged_host(raw));
}

/// A `/` and an `@` in a Postgres password: the user info ends at the `@` before
/// the host, as tokio-postgres reads it, so the description names the host only.
#[test]
fn a_postgres_password_with_a_slash_and_an_at_names_the_host_only() {
    let (_, config) = crate::postgres::connect::parse("postgres://alice:4821/6@s3cret@db:5432/app").unwrap();
    assert_eq!(Some(&b"4821/6@s3cret"[..]), config.get_password());
    assert_eq!("db:5432/app", crate::postgres::connect::describe(&config));
}

/// Pieces of 3 or more characters of `password` with a letter or digit in
/// them (separators such as `://` alone name nothing).
fn pieces_of_three(password: &str) -> Vec<String> {
    let chars: Vec<char> = password.chars().collect();
    let mut out = Vec::new();
    for start in 0..chars.len() {
        for end in start + 3..=chars.len() {
            let piece: String = chars[start..end].iter().collect();
            if piece.chars().any(|c| c.is_ascii_alphanumeric()) {
                out.push(piece);
            }
        }
    }
    out
}

/// RPC hosts and Postgres URLs; `{p}` is the password.
const D210_TEMPLATES: &[(&str, &str)] = &[
    ("rpc", "http://u:{p}@host:3000/_anycable"),
    ("rpc", "https://alice:{p}@host/rpc"),
    ("rpc", "grpc://u:{p}@h:50051"),
    ("rpc", "u:{p}@h:50051"),
    ("rpc", "grpc-list://h1:50051,u:{p}@h2:50051"),
    ("rpc", "dns:///u:{p}@h:50051"),
    ("postgres", "postgres://alice:{p}@db:5432/app"),
    ("postgres", "postgres://db/app?user=alice&password={p}"),
    ("postgres", "postgresql://alice:{p}@db/app?sslmode=disable"),
    ("postgres", "postgres://alice:4821?sslrootcert={p}@db:5432/app"),
    ("postgres", "host=db user=alice password={p} dbname=app"),
    ("postgres", "host=db user=alice password='{p}' dbname=app"),
];

/// Every text made from an RPC host or a Postgres URL: errors, start log
/// values and `Debug` output. `clients` adds the texts of the RPC clients,
/// which take longer to build (an `https://` client loads the system's CAs),
/// and the `Debug` output and errors of the Postgres settings (which parse
/// the URL again and read its CA file).
fn d210_texts(kind: &str, raw: &str, clients: bool) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    if kind == "postgres" {
        match crate::postgres::connect::parse(raw) {
            Err(e) => out.push(("postgres", e)),
            Ok((parsed, config)) => {
                out.push(("postgres description", crate::postgres::connect::description(&parsed, &config)));
                out.push(("postgres parsed debug", format!("{parsed:?}")));
            }
        }
        if clients {
            let config =
                crate::postgres::PostgresConfig { url: raw.to_owned(), ..crate::postgres::PostgresConfig::new() };
            out.push(("postgres config debug", format!("{config:?}")));
            if let Err(e) = crate::postgres::connect::ConnectSpec::from_config(&config, "--pubsub=postgres") {
                out.push(("postgres settings error", e));
            }
        }
        return out;
    }
    let config = crate::rpc::Config { host: raw.to_owned(), secret: "Ab".into(), ..crate::rpc::Config::new() };
    out.push(("rpc implementation", config.implementation()));
    out.push(("rpc config debug", format!("{config:?}")));
    out.push(("rpc start log", crate::rpc::logged_host(raw)));
    if let Err(e) = config.check_tls() {
        out.push(("rpc tls check", e));
    }
    if !clients {
        return out;
    }
    let metrics: std::sync::Arc<dyn crate::metrics::Instrumenter> =
        std::sync::Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    match crate::rpc::Controller::new(metrics, config.clone()) {
        Ok(c) => out.push(("rpc controller debug", format!("{c:?}"))),
        Err(e) => out.push(("rpc controller", e.to_string())),
    }
    match config.implementation().as_str() {
        "http" => match crate::rpc::http::HttpService::new(&config) {
            Ok(s) => out.push(("http rpc debug", format!("{s:?}"))),
            Err(e) => out.push(("http rpc", e.to_string())),
        },
        _ => match crate::rpc::grpc::GrpcClient::new(&config) {
            Ok(c) => out.push(("grpc debug", format!("{c:?}"))),
            Err(e) => out.push(("grpc", e.to_string())),
        },
    }
    out
}

/// The generated passwords: three distinctive parts joined and framed by the
/// characters that end, split, escape or quote parts of a URL or a text
/// (14,400 in all).
fn d210_generated_passwords() -> Vec<String> {
    const OUTER: &[&str] = &["", "@", "/", "?", "#", ":", "&", "`", "\"", " "];
    const INNER: &[&str] = &["", "@", "/", "?", "#", ",", "=", "%", "@/", "`", "\"", "'"];
    let mut out = Vec::with_capacity(OUTER.len() * INNER.len() * INNER.len() * OUTER.len());
    for pre in OUTER {
        for a in INNER {
            for b in INNER {
                for post in OUTER {
                    out.push(format!("{pre}Qx7m{a}Zp9L{b}wK4j{post}"));
                }
            }
        }
    }
    out
}

/// An HTTP URL whose password, from an `@` in it, reads as a host and a
/// query (`@Zp9L?a=wK4j`): one of the cases D-093 keeps showing, as the URL
/// reads as valid with that host.
fn d093_still_shown(kind: &str, raw: &str) -> bool {
    kind == "rpc"
        && crate::rpc::Config { host: raw.to_owned(), ..crate::rpc::Config::new() }.implementation() == "http"
        && crate::http_client::query_values_masked(raw)
}

/// The texts of `template` for `passwords` that show part of a password: 3 or
/// more consecutive characters of it that the same texts do not hold for
/// another password.
fn d210_shown_pieces(kind: &str, template: &str, passwords: &[String], clients: bool) -> Vec<String> {
    let baseline: String =
        d210_texts(kind, &template.replace("{p}", "Ab"), clients).into_iter().map(|(_, t)| t).collect();
    let mut shown = Vec::new();
    for password in passwords {
        let raw = template.replace("{p}", password);
        if d093_still_shown(kind, &raw) {
            continue;
        }
        let pieces = pieces_of_three(password);
        for (what, text) in d210_texts(kind, &raw, clients) {
            if let Some(piece) = pieces.iter().find(|p| text.contains(p.as_str()) && !baseline.contains(p.as_str())) {
                shown.push(format!("{what}: {raw:?} -> {text:?} (contains {piece:?})"));
            }
        }
    }
    shown
}

/// Pins D-210: no text made from an RPC host or a Postgres URL (errors, the
/// start log, `Debug` output) contains 3 or more consecutive characters of
/// its password, beyond what the same texts hold for another password: a
/// `/` or `?` and then an `@` in the password, an `@` in a `password=`
/// value, user info in a gRPC address. The generated passwords go through
/// every template's texts but the clients'; the written ones through all.
#[test]
fn deviation_d210_no_part_of_a_password_in_rpc_and_postgres_texts() {
    let generated = d210_generated_passwords();
    assert_eq!(14_400, generated.len());
    let mut written: Vec<String> = PASSWORDS.iter().map(|p| (*p).to_owned()).collect();
    written.extend(
        ["s3cret", "4821/s3cret", "Qx7m@Zp9L/wK4j", "p@ss/word", "Qx7m Zp9L wK4j", "Qx7m\\'Zp9L"].map(str::to_owned),
    );
    let mut shown = Vec::new();
    for (kind, template) in D210_TEMPLATES {
        shown.extend(d210_shown_pieces(kind, template, &generated, false));
        shown.extend(d210_shown_pieces(kind, template, &written, true));
    }
    let first: Vec<&String> = shown.iter().take(40).collect();
    assert!(shown.is_empty(), "{} texts show part of a password:\n{first:#?}", shown.len());
}

/// D-210: Postgres URLs and RPC hosts, written out.
#[test]
fn deviation_d210_postgres_and_rpc_cases_written_out() {
    let description = |url: &str| {
        let (parsed, config) = crate::postgres::connect::parse(url).unwrap();
        crate::postgres::connect::description(&parsed, &config)
    };
    assert_eq!("***", description("postgres://alice:Qx7m@Zp9L/wK4j@db:5432/app"));
    assert_eq!("***", description("postgres://db/app?user=alice&password=Qx7m@Zp9L&a=wK4j"));
    assert_eq!("db:5432/app", description("postgres://alice:4821/6@s3cret@db:5432/app"));
    assert_eq!("db:5432/app", description("postgres://alice:pw@db:5432/app"));
    assert_eq!("***", description("postgres://u:p@ss/word@host/db"));
    assert_eq!("db:5432/app", description("host=db user=alice password='a b' dbname=app"));
    // No user info read (`alice`, port 4821), but the query names a host
    // that may hold the rest of the password.
    assert_eq!("***", description("postgres://alice:4821?host=Zp9LwK4j@db:5432/app"));
    // The same with `sslrootcert`: a hidden URL's CA path is not shown either,
    // in `Debug` output or in the error of a path that cannot be read.
    let url = "postgres://alice:4821?sslrootcert=Zp9LwK4j@db:5432/app";
    let (parsed, _) = crate::postgres::connect::parse(url).unwrap();
    let debug = format!("{parsed:?}");
    assert!(!debug.contains("Zp9L"), "{debug}");
    let config = crate::postgres::PostgresConfig { url: url.into(), ..crate::postgres::PostgresConfig::new() };
    let err = crate::postgres::connect::ConnectSpec::from_config(&config, "--pubsub=postgres").err().unwrap();
    assert!(err.contains("sslrootcert in --postgres_url") && !err.contains("Zp9L"), "{err}");
    // Without an `@`, the URL reads as host `alice`, port 4821 and database
    // `s3cret`, as `postgres://db:5432/app` reads: it is shown as such.
    assert_eq!("alice:4821/s3cret", description("postgres://alice:4821/s3cret"));

    for host in ["grpc://u:s3cret@h:50051", "grpc://u:4821/s3cret@h:50051", "dns:///u:s3cret@h:50051"] {
        let grpc = crate::rpc::Config { host: host.into(), ..crate::rpc::Config::new() };
        let err = crate::rpc::grpc::GrpcClient::new(&grpc).expect_err("user info in a gRPC address").to_string();
        assert!(err.ends_with(": a gRPC address has no user name or password"), "{host}: {err}");
        assert!(!err.contains("s3cret") && !err.contains("4821"), "{host}: {err}");
    }
    let invalid = crate::rpc::Config { host: "u:Qx7m/Zp9L://wK4j@h:50051".into(), ..crate::rpc::Config::new() };
    assert_eq!("<invalid RPC host>", invalid.implementation());

    let http = crate::rpc::Config {
        host: "http://u:s3cret@host:3000/rpc".into(),
        secret: "Rt5vYh2n".into(),
        secret_base: "Lw8kTq3z".into(),
        ..crate::rpc::Config::new()
    };
    let metrics: std::sync::Arc<dyn crate::metrics::Instrumenter> =
        std::sync::Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    let controller = crate::rpc::Controller::new(metrics, http.clone()).unwrap();
    for debug in [format!("{controller:?}"), format!("{http:?}")] {
        assert!(!debug.contains("s3cret") && !debug.contains("Rt5v") && !debug.contains("Lw8k"), "{debug}");
    }
}

#[test]
fn debug_hides_configured_secrets_and_url_credentials() {
    use crate::redis::{ClientOptions, SentinelOptions};

    const SECRET: &str = "Qx7mZp9Lw";
    let mut cfg = crate::config::Config::new();
    for field in [
        &mut cfg.secret,
        &mut cfg.broadcast_key,
        &mut cfg.jwt.secret,
        &mut cfg.streams.secret,
        &mut cfg.streams.turbo_secret,
        &mut cfg.streams.cable_ready_secret,
        &mut cfg.pusher.secret,
        &mut cfg.http_broadcast.secret,
        &mut cfg.http_broadcast.secret_base,
        &mut cfg.api.secret,
        &mut cfg.api.secret_base,
        &mut cfg.rpc.secret,
        &mut cfg.rpc.secret_base,
    ] {
        *field = SECRET.into();
    }
    cfg.redis.url = format!("redis://:{SECRET}@redis:6379");
    cfg.redis.sentinels = format!("redis://:{SECRET}@sentinel:26379");
    cfg.nats.servers = format!("nats://:{SECRET}@nats:4222");
    cfg.postgres.url = format!("postgres://user:{SECRET}@db/cabby");
    cfg.rpc.host = format!("http://user:{SECRET}@host/rpc");

    let auth = crate::api::Authenticator::new(SECRET).unwrap();
    assert_eq!(auth.secret(), SECRET);
    let verifier = crate::pusher::Verifier::new("app", SECRET);
    let message = cabby_core::utils::MessageVerifier::new(SECRET);
    let client = ClientOptions {
        password: SECRET.into(),
        sentinel: SentinelOptions { password: SECRET.into(), ..Default::default() },
        ..Default::default()
    };
    for value in [&cfg as &dyn std::fmt::Debug, &auth, &verifier, &message, &client, &client.sentinel] {
        let debug = format!("{value:?}");
        assert!(debug.contains("***"));
        assert!(!debug.contains(SECRET));
        assert!(!debug.contains(&format!("{:?}", SECRET.as_bytes())));
    }
}
