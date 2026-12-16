//! Request inspection: health, headers extraction, `RequestInfo`, `FetchUID` and
//! CORS (upstream `server/{health_handler,headers_extractor,request_info,cors}.go`).

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use cabby_core::gourl;
use cabby_core::logger::LogFilter;

use crate::node::Session;

use super::{AllowedOrigins, ConnInfo, OriginMatch};

/// The parts of an incoming HTTP request the server inspects.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HttpRequest {
    pub method: String,
    /// The request target as received: a path (`/cable?x=1`) or an absolute URL.
    pub target: String,
    /// The `Host` the request was addressed to.
    pub host: String,
    /// Header fields in arrival order; names are case-insensitive.
    pub headers: Vec<(String, String)>,
    /// Peer address, `ip:port`.
    pub remote_addr: String,
    /// Whether the request arrived over TLS.
    pub tls: bool,
}

impl HttpRequest {
    /// The request as the server received it (header values that are not valid
    /// UTF-8 are converted lossily).
    pub fn from_parts(parts: &http::request::Parts, conn: &ConnInfo) -> Self {
        let target = if parts.uri.scheme().is_some() {
            parts.uri.to_string()
        } else {
            parts.uri.path_and_query().map_or_else(|| parts.uri.to_string(), |pq| pq.as_str().to_owned())
        };
        let host = parts
            .headers
            .get(http::header::HOST)
            .map(|h| String::from_utf8_lossy(h.as_bytes()).into_owned())
            .or_else(|| parts.uri.authority().map(|a| a.as_str().to_owned()))
            .unwrap_or_default();
        let headers = parts
            .headers
            .iter()
            .map(|(k, v)| (k.as_str().to_owned(), String::from_utf8_lossy(v.as_bytes()).into_owned()))
            .collect();
        HttpRequest {
            method: parts.method.as_str().to_owned(),
            target,
            host,
            headers,
            remote_addr: conn.remote_addr.map(|a| a.to_string()).unwrap_or_default(),
            tls: conn.tls,
        }
    }

    /// The first value of a header (Go `Header.Get`; `""` when missing).
    pub fn header(&self, name: &str) -> &str {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map_or("", |(_, v)| v.as_str())
    }

    /// Every line of a list header joined by `", "`, as one line means the same
    /// (RFC 9110, section 5.3; `""` when missing). Borrowed unless the header
    /// has several lines.
    pub fn header_list(&self, name: &str) -> Cow<'_, str> {
        let mut lines = self.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str());
        let first = lines.next().unwrap_or("");
        match lines.next() {
            None => Cow::Borrowed(first),
            Some(second) => Cow::Owned([first, second].into_iter().chain(lines).collect::<Vec<_>>().join(", ")),
        }
    }
}

/// A response produced by a plain HTTP handler.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// The health check reply (upstream `healthMsg`).
pub const HEALTH_MESSAGE: &[u8] = b"Ah, ha, ha, ha, stayin' alive, stayin' alive.";

/// Upstream `HealthHandler`: always 200.
pub fn health_handler(_req: &HttpRequest) -> HttpResponse {
    HttpResponse { status: 200, body: HEALTH_MESSAGE.to_vec() }
}

/// Extracts the headers forwarded to the RPC application (upstream `HeadersExtractor`;
/// `extract_headers` is upstream `FromRequest`).
pub trait HeadersExtractor {
    fn extract_headers(&self, req: &HttpRequest) -> HashMap<String, String>;
}

/// A headers extractor shared with the endpoints' tasks and threads.
pub type SharedHeadersExtractor = Arc<dyn HeadersExtractor + Send + Sync>;

/// The WebSocket subprotocol prefix that carries a token (upstream).
const ANYCABLE_TOKEN_PROTOCOL: &str = "anycable-token.";
/// Cabby's name for [`ANYCABLE_TOKEN_PROTOCOL`], read first (D-130).
const CABBY_TOKEN_PROTOCOL: &str = "cabby-token.";

/// The `Sec-WebSocket-Protocol` header as the server logs it: each token
/// protocol (`cabby-token.<token>`, `anycable-token.<token>`) keeps its name
/// with its token masked as `filter` masks other secrets; the other protocols
/// are logged as sent.
pub(crate) fn logged_protocols(protocols: &str, filter: LogFilter) -> String {
    protocols
        .split(',')
        .map(|entry| {
            let protocol = entry.trim();
            let token = [CABBY_TOKEN_PROTOCOL, ANYCABLE_TOKEN_PROTOCOL]
                .into_iter()
                .find_map(|prefix| protocol.strip_prefix(prefix).map(|token| (prefix, token)));
            match token {
                Some((prefix, token)) if !token.is_empty() => {
                    entry.replacen(protocol, &format!("{prefix}{}", filter.mask_value(token)), 1)
                }
                _ => entry.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// Upstream `remoteAddrHeader`.
pub const REMOTE_ADDR_HEADER: &str = "REMOTE_ADDR";

/// Upstream `DefaultHeadersExtractor`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DefaultHeadersExtractor {
    pub auth_header: String,
    pub headers: Vec<String>,
    pub cookies: Vec<String>,
}

impl HeadersExtractor for DefaultHeadersExtractor {
    fn extract_headers(&self, req: &HttpRequest) -> HashMap<String, String> {
        let mut res = HashMap::with_capacity(self.headers.len() + 2);

        for header in &self.headers {
            let value = req.header(header);
            let value = if header.eq_ignore_ascii_case("cookie") {
                parse_cookies(value, &self.cookies)
            } else {
                value.to_owned()
            };
            if !value.is_empty() {
                res.insert(header.clone(), value);
            }
        }

        if !self.auth_header.is_empty() {
            // A token passed as a WebSocket subprotocol: `cabby-token.<token>`
            // (D-130), else `anycable-token.<token>`; the first protocol with
            // the prefix gives the token, and an empty one is none.
            let protocols = req.header_list("sec-websocket-protocol");
            let token = [CABBY_TOKEN_PROTOCOL, ANYCABLE_TOKEN_PROTOCOL]
                .into_iter()
                .filter(|prefix| protocols.contains(prefix))
                .map(|prefix| protocols.split(',').map(str::trim).find_map(|p| p.strip_prefix(prefix)).unwrap_or(""))
                .find(|token| !token.is_empty());
            if let Some(token) = token {
                res.insert(self.auth_header.clone(), token.to_owned());
            }

            let value = req.header(&self.auth_header);
            if !value.is_empty() {
                res.insert(self.auth_header.clone(), value.to_owned());
            }
        }

        res.insert(REMOTE_ADDR_HEADER.to_owned(), split_host_port(&req.remote_addr).unwrap_or("").to_owned());
        res
    }
}

/// Keeps only the cookies named in `filter` (upstream unexported `parseCookies`),
/// as `<name>=<value>;` each. A pair is read without the spaces around it
/// (browsers separate pairs with `; `), and its value may hold `=`.
fn parse_cookies(value: &str, filter: &[String]) -> String {
    if filter.is_empty() {
        return value.to_owned();
    }
    let mut result = String::new();
    for cookie in value.split(';') {
        let cookie = cookie.trim_matches([' ', '\t']);
        let Some((name, _)) = cookie.split_once('=') else {
            continue;
        };
        if filter.iter().any(|f| f == name) {
            result.push_str(cookie);
            result.push(';');
        }
    }
    result
}

/// Go `net.SplitHostPort`, host part only (`None` on error).
fn split_host_port(addr: &str) -> Option<&str> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        let port = after.strip_prefix(':')?;
        return (!port.contains([':', '[', ']']) && !host.contains('[')).then_some(host);
    }
    let (host, port) = addr.rsplit_once(':')?;
    (!host.contains([':', '[', ']']) && !port.contains(['[', ']'])).then_some(host)
}

/// A request-handling failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct RequestError(pub String);

/// Connection request data (upstream `server.RequestInfo`).
#[derive(Clone, PartialEq, Eq, Default)]
pub struct RequestInfo {
    /// The session id.
    pub uid: String,
    /// A valid `X-Request-ID` that is not the session id (D-137): the session
    /// logs it as `request_id`. Empty otherwise.
    pub request_id: String,
    pub url: String,
    pub headers: Option<HashMap<String, String>>,
    anycable_headers: Option<HashMap<String, String>>,
    params: Option<HashMap<String, String>>,
}

impl std::fmt::Debug for RequestInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestInfo").field("uid", &self.uid).finish_non_exhaustive()
    }
}

impl RequestInfo {
    /// Upstream `NewRequestInfo` (`extractor: None` collects no headers), with
    /// a session id the server generates (D-137).
    pub fn new(req: &HttpRequest, extractor: Option<&dyn HeadersExtractor>) -> Result<RequestInfo, RequestError> {
        Self::for_session(req, extractor, false)
    }

    /// [`RequestInfo::new`] for a session whose id is a valid `X-Request-ID`
    /// when `request_id_as_session_id` is set (D-137).
    /// Otherwise the id is generated and a valid `X-Request-ID` becomes
    /// [`RequestInfo::request_id`].
    pub fn for_session(
        req: &HttpRequest,
        extractor: Option<&dyn HeadersExtractor>,
        request_id_as_session_id: bool,
    ) -> Result<RequestInfo, RequestError> {
        let mut headers = extractor.map(|e| e.extract_headers(req)).unwrap_or_default();
        headers.retain(|name, _| {
            !name.eq_ignore_ascii_case("x-anycable-restore-sid")
                && !name.eq_ignore_ascii_case("x-cabby-restore-sid")
                && !name.eq_ignore_ascii_case("x-anycable-poll-id")
                && !name.eq_ignore_ascii_case("x-cabby-poll-id")
        });

        // `X-AnyCable-*` headers; the last value of a repeated header wins.
        // `X-Cabby-<suffix>` is read as `X-AnyCable-<suffix>` and wins over it
        // unless empty (D-129).
        let mut anycable_headers = HashMap::new();
        let mut cabby_headers = HashMap::new();
        for (name, value) in &req.headers {
            if name.get(..11).is_some_and(|p| p.eq_ignore_ascii_case("x-anycable-")) {
                anycable_headers.insert(name.to_ascii_lowercase(), value.clone());
            } else if name.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("x-cabby-")) {
                cabby_headers.insert(format!("x-anycable-{}", name[8..].to_ascii_lowercase()), value);
            }
        }
        anycable_headers.extend(cabby_headers.into_iter().filter(|(_, v)| !v.is_empty()).map(|(k, v)| (k, v.clone())));

        let (uid, request_id) = if request_id_as_session_id {
            let uid = fetch_uid(req).map_err(|_| RequestError("failed to retrieve connection uid".to_owned()))?;
            let request_id = fetch_request_id(req);
            let logged = if uid == request_id { String::new() } else { request_id.to_owned() };
            (uid, logged)
        } else {
            (Session::generate_id(), fetch_request_id(req).to_owned())
        };

        let url = if url_scheme(&req.target).is_some() {
            req.target.clone()
        } else {
            let scheme = if req.tls { "https://" } else { "http://" };
            format!("{scheme}{}{}", req.host, req.target)
        };

        Ok(RequestInfo {
            uid,
            request_id,
            url: without_restore_credential(url),
            headers: Some(headers),
            anycable_headers: Some(anycable_headers),
            params: Some(parse_query(&req.target)),
        })
    }

    /// The session option that logs [`RequestInfo::request_id`] (D-137), when
    /// there is one.
    pub fn request_id_option(&self) -> Option<crate::node::SessionOption> {
        (!self.request_id.is_empty()).then(|| crate::node::SessionOption::RequestId(self.request_id.clone()))
    }

    /// The last value of a URL query parameter (`""` when missing).
    pub fn param(&self, key: &str) -> String {
        self.params.as_ref().and_then(|p| p.get(key)).cloned().unwrap_or_default()
    }

    /// The value of an `X-AnyCable-*` header, case-insensitively (`""` when
    /// missing): the `X-Cabby-*` header with the same suffix when it is set and
    /// not empty, else the `X-AnyCable-*` one (D-129).
    pub fn anycable_header(&self, key: &str) -> String {
        self.anycable_headers.as_ref().and_then(|h| h.get(&key.to_ascii_lowercase())).cloned().unwrap_or_default()
    }
}

/// Keep restore credentials in the option parser only. Preserve the raw
/// encoding and order of the other query pairs sent to the application.
pub(crate) fn without_restore_credential(url: String) -> String {
    let Some((base, query)) = url.split_once('?') else { return url };
    let has_delimiter = |raw: &str| {
        gourl::query_unescape(raw).map_or_else(
            |_| raw.as_bytes().windows(2).any(|pair| pair == b"--"),
            |v| v.windows(2).any(|pair| pair == b"--"),
        )
    };
    let keep = |part: &str| {
        let Some((key, value)) = part.split_once('=') else { return true };
        !(gourl::query_unescape(key).is_ok_and(|k| k == b"sid") && has_delimiter(value))
    };
    if query.split('&').all(keep) {
        return url;
    }
    let query = query.split('&').filter(|part| keep(part)).collect::<Vec<_>>().join("&");
    if query.is_empty() { base.to_owned() } else { format!("{base}?{query}") }
}

/// The scheme of an absolute URL (Go `url.URL.IsAbs`).
fn url_scheme(raw: &str) -> Option<&str> {
    let scheme = &raw[..raw.find(':')?];
    let mut chars = scheme.chars();
    (chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
    .then_some(scheme)
}

/// Go `url.URL.Query()` keeping the last value of each key: pairs separated by
/// `&`, `+` decodes as a space, percent-decoding; pairs with `;` or a bad escape
/// are skipped. Keys and values that are not valid UTF-8 once decoded are
/// converted lossily (D-122; Go keeps the bytes).
fn parse_query(target: &str) -> HashMap<String, String> {
    gourl::parse_query(target_query(target)).0.into_iter().map(|(key, value)| (lossy(key), lossy(value))).collect()
}

/// The first value of a query parameter of a request target, `""` when missing
/// (Go `r.URL.Query().Get(key)`; decoding as in [`RequestInfo::param`]). A value
/// that is not valid UTF-8 once decoded is converted lossily (D-122); for a
/// parameter that names something, use [`query_param_utf8`].
pub fn query_param(target: &str, key: &str) -> String {
    query_get(target_query(target), key).map(lossy).unwrap_or_default()
}

/// A query parameter whose decoded value is not valid UTF-8 (D-120).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("query parameter \"{0}\" is not valid UTF-8")]
pub struct NotUtf8(pub String);

/// [`query_param`] for a parameter that names a stream or an identifier: a
/// value that is not valid UTF-8 once decoded names nothing, and is an error
/// (D-120), so two values that differ in such bytes never read as one name.
pub fn query_param_utf8(target: &str, key: &str) -> Result<String, NotUtf8> {
    match query_get(target_query(target), key) {
        None => Ok(String::new()),
        Some(value) => String::from_utf8(value).map_err(|_| NotUtf8(key.to_owned())),
    }
}

/// The query of a request target. A request target has no fragment: Go
/// (`url.ParseRequestURI`) keeps a `#` in the query.
fn target_query(target: &str) -> &str {
    target.split_once('?').map_or("", |(_, q)| q)
}

/// The decoded first value of `key` in a query (Go `url.ParseQuery(query).Get(key)`),
/// as bytes, which need not be UTF-8.
pub(crate) fn query_get(query: &str, key: &str) -> Option<Vec<u8>> {
    gourl::parse_query(query).0.into_iter().find(|(k, _)| k == key.as_bytes()).map(|(_, v)| v)
}

fn lossy(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// Decodes the `%XX` escapes of a request path (Go's `URL.Path`) or of URL
/// credentials, to bytes, which need not be UTF-8. A string with an invalid
/// escape is kept as written: Go's server answers a request path with one
/// `400` before any handler sees it, and so does this server.
pub(crate) fn percent_decode(s: &str) -> Vec<u8> {
    gourl::path_unescape(s).unwrap_or_else(|_| s.as_bytes().to_vec())
}

/// Upstream `maxRequestIDLength`.
const MAX_REQUEST_ID_LENGTH: usize = 128;

/// The request id kept for the log context. Ignore missing or invalid values.
pub fn fetch_request_id(req: &HttpRequest) -> &str {
    let value = req.header("X-Request-ID");
    if (1..=MAX_REQUEST_ID_LENGTH).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:=+/-".contains(&b))
    {
        value
    } else {
        ""
    }
}

/// Legacy `FetchUID`, used only with `request_id_as_session_id` (D-137).
pub fn fetch_uid(req: &HttpRequest) -> Result<String, RequestError> {
    Ok(match fetch_request_id(req) {
        id if id.is_empty() || id.contains("--") => Session::generate_id(),
        id => id.to_owned(),
    })
}

/// `Access-Control-Allow-Methods` of [`write_cors_headers`].
pub const CORS_ALLOW_METHODS: &str = "POST, OPTIONS";

/// The headers of [`CORS_ALLOW_HEADERS`], as a literal that endpoints which
/// allow more extend with `concat!`.
macro_rules! cors_allow_headers {
    () => {
        "Origin, X-Requested-With, X-Request-ID, Content-Type, Accept, X-CSRF-Token, Authorization"
    };
}
pub(crate) use cors_allow_headers;

/// `Access-Control-Allow-Headers` of [`write_cors_headers`].
pub const CORS_ALLOW_HEADERS: &str = cors_allow_headers!();

/// What an endpoint's CORS responses allow besides the origin: the methods
/// and request headers, and the response headers a page's script may read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cors {
    pub allow_methods: &'static str,
    pub allow_headers: &'static str,
    /// `Access-Control-Expose-Headers`; `None` sends none.
    pub expose_headers: Option<&'static str>,
}

impl Cors {
    /// Of the HTTP broadcast endpoint, the API's publish endpoint and the
    /// Pusher REST API (upstream `WriteCORSHeaders`).
    pub const DEFAULT: Self =
        Self { allow_methods: CORS_ALLOW_METHODS, allow_headers: CORS_ALLOW_HEADERS, expose_headers: None };
}

/// Upstream `WriteCORSHeaders`: [`write_cors_headers_with`] and [`Cors::DEFAULT`].
pub fn write_cors_headers(headers: &mut http::HeaderMap, origin: &str, origins: &AllowedOrigins) {
    write_cors_headers_with(headers, origin, origins, &Cors::DEFAULT);
}

/// The CORS headers of a response to `origin`: an empty setting allows any
/// origin. Credentials are allowed only for an origin an entry names (D-186):
/// an origin allowed through `*` (or an empty setting) is answered as for
/// requests without cookies or authorization. Headers the map already had are
/// replaced: a denied origin gets no `Access-Control-Allow-Origin`, an origin
/// no entry names no credentials header. The methods, request headers and
/// exposed headers are `cors`'s (D-208 for SSE, Durable Streams and the API's
/// presence endpoint).
pub fn write_cors_headers_with(headers: &mut http::HeaderMap, origin: &str, origins: &AllowedOrigins, cors: &Cors) {
    use http::HeaderValue;
    use http::header::{
        ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
        ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, VARY,
    };

    let allowed = origins.allowed(origin);
    if origins.allows_any() {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    } else {
        headers.append(VARY, HeaderValue::from_static("Origin"));
        match HeaderValue::from_str(&origin.to_lowercase()) {
            Ok(value) if allowed != OriginMatch::Denied => {
                headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, value);
            }
            _ => {
                headers.remove(ACCESS_CONTROL_ALLOW_ORIGIN);
            }
        }
    }
    headers.insert(ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static(cors.allow_methods));
    if allowed == OriginMatch::Listed {
        headers.insert(ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
    } else {
        headers.remove(ACCESS_CONTROL_ALLOW_CREDENTIALS);
    }
    headers.insert(ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static(cors.allow_headers));
    match cors.expose_headers {
        Some(expose) => headers.insert(ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static(expose)),
        None => headers.remove(ACCESS_CONTROL_EXPOSE_HEADERS),
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A policy without exposed headers leaves none in the map, as the other
    /// headers it writes replace the ones the map had.
    #[test]
    fn cors_headers_replace_the_exposed_headers() {
        let mut headers = http::HeaderMap::new();
        let origins = AllowedOrigins::new("");
        let exposing = Cors { expose_headers: Some("ETag"), ..Cors::DEFAULT };
        write_cors_headers_with(&mut headers, "https://a.example", &origins, &exposing);
        assert_eq!("ETag", headers[http::header::ACCESS_CONTROL_EXPOSE_HEADERS]);
        write_cors_headers_with(&mut headers, "https://a.example", &origins, &Cors::DEFAULT);
        assert!(!headers.contains_key(http::header::ACCESS_CONTROL_EXPOSE_HEADERS), "{headers:?}");
    }

    /// Low (HTTP framing): Go's `url.QueryUnescape` needs two hex digits after
    /// `%`; a pair with an invalid escape such as `%+f` is skipped. Before,
    /// `%+f` decoded to `\x0f` (Rust's integer parsing accepts a sign).
    #[test]
    fn query_escapes_need_two_hex_digits() {
        assert_eq!("", query_param("/events?stream=%+f", "stream"));
        assert_eq!("", query_param("/events?stream=%-1", "stream"));
        assert_eq!("b", query_param("/events?stream=%+f&stream=b", "stream"));
        assert_eq!("a b\u{f}", query_param("/events?stream=a+b%0F", "stream"));
        // Request targets have no fragment (Go keeps `#` in the query).
        assert_eq!("a#frag", query_param("/events?stream=a#frag", "stream"));
    }

    /// Paths and URL credentials: escapes decode to bytes, which need not be
    /// UTF-8, and `+` stays; a string with an invalid escape is kept as written.
    #[test]
    fn percent_decodes_paths() {
        assert_eq!(b"/a b+c/\xff".to_vec(), percent_decode("/a%20b+c/%FF"));
        assert_eq!(b"/a%2/%41".to_vec(), percent_decode("/a%2/%41"));
        assert_eq!(b"/a%+1".to_vec(), percent_decode("/a%+1"));
        assert_eq!(b"/plain".to_vec(), percent_decode("/plain"));
    }

    #[test]
    fn splits_host_port_like_go() {
        assert_eq!(Some("192.0.2.1"), split_host_port("192.0.2.1:1234"));
        assert_eq!(Some("::1"), split_host_port("[::1]:80"));
        assert_eq!(None, split_host_port("::1:80"));
        assert_eq!(None, split_host_port(""));
        assert_eq!(None, split_host_port("host"));
    }

    #[test]
    fn parses_queries_like_go() {
        let q = parse_query("/cable?a=1&b=x+y&c=%41&bad=%zz&semi=1;2&a=2#frag");
        // No fragment in a request target: Go keeps `#` in the query.
        assert_eq!(Some("2#frag"), q.get("a").map(String::as_str));
        assert_eq!(Some("x y"), q.get("b").map(String::as_str));
        assert_eq!(Some("A"), q.get("c").map(String::as_str));
        assert!(!q.contains_key("bad"));
        assert!(!q.contains_key("semi"));
    }

    #[test]
    fn query_param_takes_the_first_value() {
        assert_eq!("1", query_param("/x?a=1&a=2", "a"));
        assert_eq!("x y#a=3", query_param("/x?b=x+y#a=3", "b"));
        assert_eq!("", query_param("/x?bad=%zz", "bad"));
        assert_eq!("", query_param("/x", "a"));
    }

    /// Pins D-120's helper: a value that is not valid UTF-8 once decoded is an
    /// error for a parameter that names something; the encoded U+FFFD and other
    /// UTF-8 values are names. A missing parameter is empty, as before.
    #[test]
    fn deviation_d120_names_must_be_valid_utf8() {
        let not_utf8 = |target: &str| query_param_utf8(target, "stream").unwrap_err().to_string();
        for target in ["/e?stream=%ff", "/e?stream=%fe", "/e?stream=a%C3", "/e?stream=%ff&stream=b"] {
            assert_eq!("query parameter \"stream\" is not valid UTF-8", not_utf8(target), "{target}");
        }
        assert_eq!(Ok("\u{FFFD}".to_owned()), query_param_utf8("/e?stream=%EF%BF%BD", "stream"));
        assert_eq!(Ok("café b".to_owned()), query_param_utf8("/e?stream=caf%C3%A9+b", "stream"));
        assert_eq!(Ok("b".to_owned()), query_param_utf8("/e?stream=%zz&stream=b", "stream"));
        assert_eq!(Ok(String::new()), query_param_utf8("/e?other=%ff", "stream"));
    }

    /// Pins D-122: other parameters keep their lossy decoding (Go keeps the
    /// bytes), in `query_param` and in a request's `RequestInfo`.
    #[test]
    fn deviation_d122_other_values_that_are_not_utf8_are_decoded_lossily() {
        assert_eq!("\u{FFFD}", query_param("/e?offset=%ff", "offset"));
        assert_eq!("a\u{FFFD}", query_param("/e?offset=a%C3", "offset"));
        let req = HttpRequest { target: "/cable?sid=%ff&pi=%fe&%ff=1".into(), ..Default::default() };
        let info = RequestInfo::new(&req, None).unwrap();
        assert_eq!(("\u{FFFD}".to_owned(), "\u{FFFD}".to_owned()), (info.param("sid"), info.param("pi")));
        assert_eq!("1", info.param("\u{FFFD}"));
    }

    fn info_with_headers(headers: &[(&str, &str)]) -> RequestInfo {
        let headers = headers.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        RequestInfo::new(&HttpRequest { target: "/cable".into(), headers, ..Default::default() }, None).unwrap()
    }

    /// Pins D-129: an `X-AnyCable-<suffix>` header the server reads is read as
    /// `X-Cabby-<suffix>` first (names compared case-insensitively, the last
    /// value of a repeated header). The Cabby header wins when both are set; an
    /// empty or missing one leaves the AnyCable header, which reads as before.
    #[test]
    fn deviation_d129_cabby_headers_are_read_before_anycable_headers() {
        let restore = |headers: &[(&str, &str)]| info_with_headers(headers).anycable_header("X-ANYCABLE-RESTORE-SID");
        assert_eq!("c1", restore(&[("x-cabby-restore-sid", "c1")]));
        assert_eq!("c1", restore(&[("X-CABBY-RESTORE-SID", "c1")]));
        assert_eq!("c2", restore(&[("x-cabby-restore-sid", "c1"), ("X-Cabby-Restore-Sid", "c2")]));
        assert_eq!("c1", restore(&[("x-anycable-restore-sid", "a1"), ("x-cabby-restore-sid", "c1")]));
        assert_eq!("c1", restore(&[("x-cabby-restore-sid", "c1"), ("x-anycable-restore-sid", "a1")]));
        assert_eq!("a1", restore(&[("x-cabby-restore-sid", ""), ("x-anycable-restore-sid", "a1")]));
        assert_eq!("a1", restore(&[("x-anycable-restore-sid", "a1")]));
        assert_eq!("", restore(&[("x-cabby-restore-sid", "")]));
        assert_eq!("", restore(&[("x-cabby-other", "c1")]));
        // Any suffix, as for `X-AnyCable-*`; a key without the prefix names nothing.
        let info = info_with_headers(&[("X-Cabby-Sid", "432"), ("x-anycable-ping-interval", "10")]);
        assert_eq!("432", info.anycable_header("X-ANYCABLE-SID"));
        assert_eq!("10", info.anycable_header("x-anycable-ping-interval"));
        assert_eq!("", info.anycable_header("SID"));
        assert_eq!("", info.anycable_header("X-CABBY-SID"));
    }

    fn jwt_from_protocols(protocols: &str, auth_value: &str) -> Option<String> {
        let mut headers = vec![("Sec-WebSocket-Protocol".to_owned(), protocols.to_owned())];
        if !auth_value.is_empty() {
            headers.push(("x-jid".to_owned(), auth_value.to_owned()));
        }
        let req = HttpRequest { headers, remote_addr: "192.0.2.1:1234".into(), ..Default::default() };
        let extractor = DefaultHeadersExtractor { auth_header: "x-jid".into(), ..Default::default() };
        extractor.extract_headers(&req).remove("x-jid")
    }

    /// Pins D-130: a token in the WebSocket subprotocols as `cabby-token.<jwt>`
    /// is read as `anycable-token.<jwt>` is (the first such protocol, trimmed;
    /// an empty token is none; the auth header itself wins). With both, the
    /// `cabby-token.` one wins unless it is empty. `anycable-token.` alone
    /// reads as before.
    #[test]
    fn deviation_d130_cabby_token_subprotocol_carries_the_jwt() {
        let token = |protocols: &str| jwt_from_protocols(protocols, "");
        assert_eq!(Some("c1".into()), token("actioncable-v1-json,cabby-token.c1"));
        assert_eq!(Some("c1".into()), token("actioncable-v1-json, cabby-token.c1 ,cabby-token.c2"));
        assert_eq!(Some("c1".into()), token("anycable-token.a1, cabby-token.c1"));
        assert_eq!(Some("c1".into()), token("cabby-token.c1, anycable-token.a1"));
        assert_eq!(Some("a1".into()), token("cabby-token., anycable-token.a1"));
        assert_eq!(Some("a1".into()), token("actioncable-v1-json,anycable-token.a1"));
        assert_eq!(None, token("actioncable-v1-json,cabby-token."));
        assert_eq!(None, token("actioncable-v1-json, xcabby-token.c1"));
        assert_eq!(Some("hdr".into()), jwt_from_protocols("cabby-token.c1", "hdr"));
    }

    /// A token on another `Sec-WebSocket-Protocol` line than the first is read
    /// as if the lines were one list (RFC 6455, section 11.3.4).
    #[test]
    fn a_token_subprotocol_on_a_later_line_carries_the_jwt() {
        let lines = |lines: &[&str]| {
            let headers = lines.iter().map(|l| ("Sec-WebSocket-Protocol".to_owned(), (*l).to_owned())).collect();
            let req = HttpRequest { headers, remote_addr: "192.0.2.1:1234".into(), ..Default::default() };
            let extractor = DefaultHeadersExtractor { auth_header: "x-jid".into(), ..Default::default() };
            extractor.extract_headers(&req).remove("x-jid")
        };
        assert_eq!(Some("t1".into()), lines(&["actioncable-v1-json", "cabby-token.t1"]));
        assert_eq!(Some("a1".into()), lines(&["anycable-token.a1", "cabby-token."]));
        assert_eq!(Some("c1".into()), lines(&["anycable-token.a1", "cabby-token.c1"]));
        assert_eq!(None, lines(&["actioncable-v1-json", "graphql-ws"]));
    }

    /// A token sent as a subprotocol is logged masked, as the log filter masks
    /// other secrets (the first and last two characters of a long value); the
    /// protocol names, the other protocols and the separators stay as sent.
    /// With filtering off, the header is logged as sent.
    #[test]
    fn token_subprotocols_are_masked_in_logs() {
        let on = LogFilter { enabled: true };
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJleHQiOiJ1c2VyIn0.c2lnbmF0dXJlMTIz";
        assert_eq!(
            "actioncable-v1-json, cabby-token.ey***Iz",
            logged_protocols(&format!("actioncable-v1-json, cabby-token.{jwt}"), on)
        );
        assert_eq!("anycable-token.ey***Iz,mqtt", logged_protocols(&format!("anycable-token.{jwt},mqtt"), on));
        assert_eq!(
            "cabby-token.ey***Iz , anycable-token.***",
            logged_protocols(&format!("cabby-token.{jwt} , anycable-token.abc"), on)
        );
        for unchanged in ["actioncable-v1-json", "cabby-token.", "xcabby-token.abcdefghij", ""] {
            assert_eq!(unchanged, logged_protocols(unchanged, on));
        }
        let header = format!("actioncable-v1-json, cabby-token.{jwt}");
        assert_eq!(header, logged_protocols(&header, LogFilter { enabled: false }));
    }

    /// The cookie filter (`--rpc_proxy_cookies`) reads a `Cookie` header as
    /// browsers send it: pairs separated by `; `, values that hold `=`. A
    /// kept cookie is passed as `<name>=<value>;`, without the space.
    #[test]
    fn the_cookie_filter_reads_browser_cookie_headers() {
        let filter = vec!["_session_id".to_owned(), "token".to_owned()];
        assert_eq!("_session_id=abc;", parse_cookies("theme=dark; _session_id=abc; lang=en", &filter));
        assert_eq!("token=YWJjZA==;", parse_cookies("token=YWJjZA==", &filter));
        assert_eq!("token=a=b;_session_id=x;", parse_cookies("token=a=b;\t_session_id=x ;other=1", &filter));
        // A pair without `=` and an empty name are skipped, as before.
        assert_eq!("", parse_cookies("_session_id; =token; token", &filter));
        assert_eq!("theme=dark; lang=en", parse_cookies("theme=dark; lang=en", &[]), "no filter: the header as sent");
    }

    #[test]
    fn generates_21_character_uids() {
        let uid = fetch_uid(&HttpRequest::default()).unwrap();
        assert_eq!(21, uid.len());
    }

    #[test]
    fn deviation_d137_delimiter_stays_in_the_request_id_only() {
        let info = session_info(Some("foo--bar"), true);
        assert_eq!("foo--bar", info.request_id);
        assert_eq!(21, info.uid.len());
        assert!(info.uid.bytes().all(|b| b.is_ascii_alphanumeric()));
    }

    fn session_info(request_id: Option<&str>, request_id_as_session_id: bool) -> RequestInfo {
        let headers = request_id.map(|v| vec![("X-Request-ID".to_owned(), v.to_owned())]).unwrap_or_default();
        let req = HttpRequest { target: "/cable".into(), headers, ..Default::default() };
        RequestInfo::for_session(&req, None, request_id_as_session_id).unwrap()
    }

    fn generated(uid: &str) {
        assert_eq!(21, uid.len(), "{uid}");
        assert!(uid.bytes().all(|b| b.is_ascii_alphanumeric()), "{uid}");
    }

    /// Pins D-137: by default the session id is generated, also when the
    /// request has a valid `X-Request-ID`, which is kept for the log context.
    /// `RequestInfo::new` is the default.
    #[test]
    fn deviation_d137_the_server_generates_the_session_id() {
        let longest = "r".repeat(MAX_REQUEST_ID_LENGTH);
        for request_id in ["external-request-id", "2025.1234", "Zm9vYmFy/+=", "a:b_c", longest.as_str()] {
            let info = session_info(Some(request_id), false);
            generated(&info.uid);
            assert_eq!(request_id, info.request_id);
        }
        let req = HttpRequest { headers: vec![("x-request-id".into(), "external".into())], ..Default::default() };
        let info = RequestInfo::new(&req, None).unwrap();
        generated(&info.uid);
        assert_eq!("external", info.request_id);
        let other = RequestInfo::new(&req, None).unwrap();
        assert_ne!(info.uid, other.uid, "each request gets its own session id");
    }

    /// Pins D-137: with `request_id_as_session_id`, a valid `X-Request-ID` is
    /// the session id, and nothing else is logged.
    #[test]
    fn deviation_d137_request_id_as_session_id_uses_a_valid_request_id() {
        let longest = "r".repeat(MAX_REQUEST_ID_LENGTH);
        for request_id in ["external-request-id", "2025.1234", longest.as_str()] {
            let info = session_info(Some(request_id), true);
            assert_eq!((request_id, ""), (info.uid.as_str(), info.request_id.as_str()));
        }
    }

    /// Pins D-137: an invalid `X-Request-ID` is never the session id and
    /// is not logged, with the setting on or off.
    #[test]
    fn deviation_d137_an_invalid_request_id_is_ignored() {
        let long = "r".repeat(MAX_REQUEST_ID_LENGTH + 1);
        for request_id in [
            "",
            long.as_str(),
            "with space",
            "new\tline",
            "del\u{7f}",
            "юникод",
            "~!",
            r#"a","user_id":"1"#,
            "<script>",
            r"a\b",
            "a'b",
        ] {
            for request_id_as_session_id in [false, true] {
                let info = session_info(Some(request_id), request_id_as_session_id);
                generated(&info.uid);
                assert_eq!("", info.request_id, "{request_id:?}");
            }
        }
    }

    /// Pins D-137: without `X-Request-ID` the session id is generated and no
    /// request id is recorded (nothing is allocated for it).
    #[test]
    fn deviation_d137_without_a_request_id_nothing_is_recorded() {
        for request_id_as_session_id in [false, true] {
            let info = session_info(None, request_id_as_session_id);
            generated(&info.uid);
            assert_eq!((0, 0), (info.request_id.len(), info.request_id.capacity()));
        }
    }

    #[test]
    fn without_restore_credential_strips_malformed_escape_with_delimiter() {
        assert_eq!(
            "http://example.test/cable?keep=1",
            without_restore_credential("http://example.test/cable?sid=abc--TOKEN%ZZ&keep=1".into())
        );
        assert_eq!(
            "http://example.test/cable?sid=plain%ZZ&keep=1",
            without_restore_credential("http://example.test/cable?sid=plain%ZZ&keep=1".into())
        );
    }
}
