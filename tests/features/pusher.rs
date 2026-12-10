//! Pusher feature scenarios: public channels with REST triggers, private
//! channel client events, presence channels and the channel users API. The
//! Ruby `Pusher::Client` (pusher-http-ruby < 2.0.4) is replaced by the signed
//! REST requests of `cabby_testkit::pusher_auth`.

use std::time::Duration;

use cabby_testkit::pusher_auth::{channel_auth, get_channel_users, now_timestamp, signed_target};
use cabby_testkit::raw_http;
use cabby_testkit::wsdirector::{Client, Connection, Expect, Protocol, StepError};
use serde_json::json;

use crate::support::*;

/// A connected client and the socket id of its `pusher:connection_established`
/// (the server chooses it, D-205; upstream sets it with `x-request-id`).
fn pusher_client(url: &str) -> Result<(Client, String), StepError> {
    let mut c = wsd(url, Protocol::Base, Connection::default())?;
    let established = c.receive(&established())?;
    let data: serde_json::Value = established["data"]
        .as_str()
        .and_then(|d| serde_json::from_str(d).ok())
        .ok_or_else(|| StepError::Client(format!("connection_established without data: {established}")))?;
    let socket_id = data["socket_id"].as_str().unwrap_or_default().to_owned();
    Ok((c, socket_id))
}

fn established() -> Expect {
    Expect::Partial(json!({"event": "pusher:connection_established"}))
}

/// upstream: features/pusher.testfile#scenario
/// note: `sleep 3` replaced by waiting for pusher_internal:subscription_succeeded before the REST trigger
/// The upstream "sleep 3 # Wait a bit to ensure connection and subscription"
/// becomes waiting for `pusher_internal:subscription_succeeded` before the
/// REST trigger.
#[test]
fn pusher() {
    let sut = launch(
        &["--pusher_app_id=my-test-id", "--public_streams", "--pusher_secret=oaugc1", "--pusher_app_key=detox"],
        &[],
    );
    let url = ws_url(&sut, "/app/detox");

    let result = (|| -> Result<(), StepError> {
        let mut c = wsd(&url, Protocol::Base, Connection::default())?;
        c.receive(&established())?;
        c.send(&json!({"event": "pusher:subscribe", "data": {"channel": "test-pusher-channel", "auth": ""}}));
        c.receive(&Expect::Partial(json!({"event": "pusher_internal:subscription_succeeded"})))?;

        // pusher_client.trigger("test-pusher-channel", "test-event", {"message":"Hello from Pusha"})
        let body =
            br#"{"name":"test-event","channels":["test-pusher-channel"],"data":"{\"message\":\"Hello from Pusha\"}"}"#;
        let target = signed_target("POST", "/apps/my-test-id/events", "detox", "oaugc1", &now_timestamp(), Some(body));
        let res = raw_http::request(sut.addr(), "POST", &target, &[("Content-Type", "application/json")], Some(body))
            .map_err(|e| StepError::Client(format!("trigger: {e:#}")))?;
        // pusher-http-ruby accepts 200 and 202.
        if !matches!(res.status, 200 | 202) {
            return Err(StepError::Client(format!("trigger returned {}: {}", res.status, res.text())));
        }

        c.receive(&Expect::Partial(json!({"event": "test-event", "channel": "test-pusher-channel"})))?;
        Ok(())
    })();

    assert_groups(&[("default", result)]);
}

/// upstream: features/pusher-private.testfile#scenario
/// note: wait_all barriers become sequential steps
/// note: Deviation D-205: each client signs for the socket id of its `pusher:connection_established` (upstream chooses it with `x-request-id`)
#[test]
fn pusher_private() {
    let sut = launch(
        &["--pusher_app_id=my-test-id", "--pusher_app_key=ballard", "--public_streams", "--pusher_secret=oaugc1"],
        &[],
    );
    let url = ws_url(&sut, "/app/ballard");
    let subscribe = |(c, socket_id): &mut (Client, String)| -> Result<(), StepError> {
        c.send(&json!({
            "event": "pusher:subscribe",
            "data": {"channel": "private-test", "auth": channel_auth("ballard", "oaugc1", &format!("{socket_id}:private-test"))},
        }));
        c.receive(&Expect::Partial(json!({"event": "pusher_internal:subscription_succeeded"}))).map(drop)
    };

    let mut publisher = pusher_client(&url);
    let mut subscriber = pusher_client(&url);
    let publisher_result = publisher.as_mut().map_err(|e| e.clone()).and_then(subscribe);
    let subscriber_result = subscriber.as_mut().map_err(|e| e.clone()).and_then(subscribe);
    // wait_all: both are subscribed.
    let (publisher_result, subscriber_result) = match (publisher_result, subscriber_result, publisher, subscriber) {
        (Ok(()), Ok(()), Ok((mut p, _)), Ok((mut s, _))) => {
            p.send(&json!({
                "event": "client-forgotten",
                "channel": "private-test",
                "data": {"body": "funeral_without_applause"},
            }));
            let got = s.receive(&Expect::Exact(json!({
                "event": "client-forgotten",
                "channel": "private-test",
                "data": {"body": "funeral_without_applause"},
            })));
            (Ok(()), got.map(drop))
        }
        (p, s, ..) => (p, s),
    };

    assert_groups(&[("publisher", publisher_result), ("subscriber", subscriber_result)]);
}

/// upstream: features/pusher-presence.testfile#scenario
/// note: wait_all barriers become sequential steps; channel users polled once per second, at most 6 times (inherent polling)
/// note: --pusher_api_port gets a reserved port with the server start, which waits until it listens and is retried on new ports if one is taken (upstream: the fixed port 8087)
/// note: Deviation D-205: each client signs for the socket id of its `pusher:connection_established` (upstream chooses it with `x-request-id`)
/// note: Deviation D-204: the channel users request carries the application key as `auth_key`
/// The two `wait_all` barriers order the clients: the second connects after
/// the first has joined. The channel users are then polled over the REST API
/// once per second, at most 6 times (upstream: `sleep 1` per poll until both
/// users are seen or more than 5 s have passed), while both stay connected.
#[test]
fn pusher_presence() {
    let (sut, api_port) = launch_with_port(
        &[
            "--pusher_app_id=my-test-id",
            "--pusher_app_key=ballard",
            "--public_streams",
            "--pusher_secret=oaugc1",
            "--broker=memory",
        ],
        &[],
        "--pusher_api_port={port}",
    );
    let url = ws_url(&sut, "/app/ballard");
    let join = |(c, socket_id): &mut (Client, String), user: &str, name: &str, succeeded: &str| {
        let channel_data = json!({"user_id": user, "user_info": {"name": name}}).to_string();
        c.send(&json!({
            "event": "pusher:subscribe",
            "data": {
                "channel": "presence-test",
                "auth": channel_auth("ballard", "oaugc1", &format!("{socket_id}:presence-test:{channel_data}")),
                "channel_data": channel_data,
            },
        }));
        c.receive(&Expect::Partial(json!({"event": "pusher_internal:subscription_succeeded", "data": succeeded})))
            .map(drop)
    };

    let mut first = pusher_client(&url);
    let first_joined = first.as_mut().map_err(|e| e.clone()).and_then(|c| {
        join(c, "312", "Vova", r#"{"presence":{"count":1,"ids":["312"],"hash":{"312":{"name":"Vova"}}}}"#)
    });
    // wait_all
    let mut second = pusher_client(&url);
    let second_result = second.as_mut().map_err(|e| e.clone()).and_then(|c| {
        join(
            c,
            "42",
            "Lolo",
            r#"{"presence":{"count":2,"ids":["312","42"],"hash":{"312":{"name":"Vova"},"42":{"name":"Lolo"}}}}"#,
        )
    });
    let first_result = first_joined.and_then(|()| {
        first.as_mut().map_err(|e| e.clone())?.0.receive(&Expect::Partial(json!({
            "event": "pusher_internal:member_added",
            "channel": "presence-test",
            "data": r#"{"user_id":"42","user_info":{"name":"Lolo"}}"#,
        })))
    });

    let mut user_ids = std::collections::BTreeSet::new();
    for attempt in 0..6 {
        if attempt > 0 {
            std::thread::sleep(Duration::from_secs(1));
        }
        let users = get_channel_users("my-test-id", "ballard", "oaugc1", "presence-test", |method, target| {
            let res = raw_http::request(local(api_port), method, target, &[], None).expect("channel users request");
            (res.status, res.body)
        });
        user_ids.extend(users.unwrap_or_else(|e| panic!("channel_users: {e}")));
        if user_ids.len() == 2 {
            break;
        }
    }

    assert_groups(&[("first", first_result.map(drop)), ("second", second_result)]);
    let expected: std::collections::BTreeSet<String> = ["312".to_owned(), "42".to_owned()].into();
    assert_eq!(expected, user_ids, "Channel users fetched over API don't match");
    drop((first, second));
}

/// regression-for: features/pusher-private.testfile#scenario
/// note: Cabby-only: the client event the subscriber receives must have exactly the expected keys (wsdirector's exact match, kept in the translation, accepts `{}` or a frame with keys missing)
#[test]
fn pusher_private_frames_are_exact() {
    let sut = launch(
        &["--pusher_app_id=my-test-id", "--pusher_app_key=ballard", "--public_streams", "--pusher_secret=oaugc1"],
        &[],
    );
    let url = ws_url(&sut, "/app/ballard");
    let subscribe = || -> Result<Client, StepError> {
        let (mut c, socket_id) = pusher_client(&url)?;
        c.send(&json!({
            "event": "pusher:subscribe",
            "data": {"channel": "private-test", "auth": channel_auth("ballard", "oaugc1", &format!("{socket_id}:private-test"))},
        }));
        c.receive(&Expect::Partial(json!({"event": "pusher_internal:subscription_succeeded"})))?;
        Ok(c)
    };

    let result = (|| -> Result<(), StepError> {
        let mut publisher = subscribe()?;
        let mut subscriber = subscribe()?;
        publisher.send(&json!({
            "event": "client-forgotten",
            "channel": "private-test",
            "data": {"body": "funeral_without_applause"},
        }));
        subscriber.receive(&Expect::Strict(json!({
            "event": "client-forgotten",
            "channel": "private-test",
            "data": {"body": "funeral_without_applause"},
        })))?;
        Ok(())
    })();

    assert_groups(&[("subscriber", result)]);
}
