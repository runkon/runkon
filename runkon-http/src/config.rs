//! [`HttpConfig`]: which hosts and origins may use the routes, how many operations run at
//! once, and what drives the live updates.

use std::num::NonZeroUsize;

use axum::http::uri::Authority;

use crate::live::LiveUpdates;

/// The hosts allowed by default: the names of the local machine, on any port.
pub const LOOPBACK_HOSTS: [&str; 3] = ["localhost", "127.0.0.1", "[::1]"];

const DEFAULT_MAX_BLOCKING: NonZeroUsize = match NonZeroUsize::new(8) {
    Some(limit) => limit,
    None => NonZeroUsize::MIN,
};

/// What the host decides about the routes. The default allows [`LOOPBACK_HOSTS`], no
/// origins, and 8 operations at once, and looks for changes every 2 seconds.
#[derive(Debug, Clone)]
pub struct HttpConfig {
    hosts: Vec<HostName>,
    origins: Vec<Origin>,
    max_blocking: NonZeroUsize,
    live: Option<LiveUpdates>,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            hosts: LOOPBACK_HOSTS
                .iter()
                .filter_map(|host| HostName::parse(host))
                .collect(),
            origins: Vec::new(),
            max_blocking: DEFAULT_MAX_BLOCKING,
            live: None,
        }
    }
}

impl HttpConfig {
    /// Answer requests for these hosts only. This replaces the list, so name the loopback
    /// hosts again ([`LOOPBACK_HOSTS`]) to keep them. An empty list refuses every request.
    ///
    /// An entry is a name or an address as it is in a URL, such as `runkon.example.com` or
    /// `[::1]`. Without a port it allows any port. With one (`localhost:3000`) it allows
    /// only a request that names that port; browsers leave out 80 for `http` and 443 for
    /// `https`, so list such a host without it. Case doesn't matter. There are no wildcards.
    ///
    /// Errors: [`ConfigError::InvalidHost`] for an entry that could never match, such as one
    /// with a scheme or a path.
    pub fn with_hosts(
        mut self,
        hosts: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self, ConfigError> {
        self.hosts = hosts
            .into_iter()
            .map(|host| entry(host.as_ref(), HostName::parse, ConfigError::InvalidHost))
            .collect::<Result<_, _>>()?;
        Ok(self)
    }

    /// Accept changes from pages of these origins. This replaces the list, which is empty by
    /// default. A request with no `Origin`, as from a command line tool, needs no entry.
    ///
    /// A page that the host serves itself sends an `Origin` with its changes too, so list it:
    ///
    /// ```
    /// # fn main() -> Result<(), runkon_http::ConfigError> {
    /// // The app is at http://localhost:3000, and so are these routes.
    /// let config = runkon_http::HttpConfig::default().with_origins(["http://localhost:3000"])?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The list is for pages of the same site, such as another port or subdomain. A request
    /// that the browser marks `Sec-Fetch-Site: cross-site` is refused also when its origin is
    /// listed.
    ///
    /// An entry is a scheme, a host and a port unless it is the scheme's default, with no
    /// path: `https://app.example.com`, `tauri://localhost`.
    ///
    /// Errors: [`ConfigError::InvalidOrigin`] for an entry that could never match, such as
    /// one with a path (also a lone `/` at the end) or `null`.
    pub fn with_origins(
        mut self,
        origins: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self, ConfigError> {
        self.origins = origins
            .into_iter()
            .map(|origin| entry(origin.as_ref(), Origin::parse, ConfigError::InvalidOrigin))
            .collect::<Result<_, _>>()?;
        Ok(self)
    }

    /// Run at most `max` operations at once; more wait their turn. Operations block on the
    /// store, so they run on tokio's blocking threads, which the rest of the server also
    /// uses. The limit is per router, and its clones share it.
    #[must_use]
    pub fn with_max_blocking(mut self, max: NonZeroUsize) -> Self {
        self.max_blocking = max;
        self
    }

    /// Send the changes that `live` finds to `GET /events`. Keep a clone to
    /// [`close`](LiveUpdates::close) it: **a host that shuts down gracefully must do that**,
    /// or an open `GET /events` holds the shutdown up.
    ///
    /// Routers that get the same `live`, also through a clone of this config, share its
    /// watcher. Without this, each router has one of its own over its pools, which polls
    /// every 2 seconds while someone is connected and can't be closed.
    #[must_use]
    pub fn with_live_updates(mut self, live: LiveUpdates) -> Self {
        self.live = Some(live);
        self
    }

    pub(crate) fn live_updates(&self) -> Option<&LiveUpdates> {
        self.live.as_ref()
    }

    pub(crate) fn max_blocking(&self) -> usize {
        self.max_blocking.get()
    }

    /// The lists of hosts and origins, for [`RequestChecks`](crate::RequestChecks), which
    /// needs nothing else of the config.
    pub(crate) fn allowed(&self) -> Allowed {
        Allowed {
            hosts: self.hosts.clone(),
            origins: self.origins.clone(),
        }
    }

    /// Whether `host`, as a request names it, is in the list.
    #[cfg(test)]
    fn allows_host(&self, host: &str) -> bool {
        self.allowed().allows_host(host)
    }
}

/// The hosts and origins of an [`HttpConfig`], without its other parts.
#[derive(Debug, Clone)]
pub(crate) struct Allowed {
    hosts: Vec<HostName>,
    origins: Vec<Origin>,
}

impl Allowed {
    /// Whether `host`, as a request names it, is in the list.
    pub(crate) fn allows_host(&self, host: &str) -> bool {
        HostName::parse(host).is_some_and(|host| {
            self.hosts.iter().any(|allowed| {
                allowed.name == host.name && (allowed.port.is_none() || allowed.port == host.port)
            })
        })
    }

    /// Whether `origin`, as a request names it, is in the list.
    pub(crate) fn allows_origin(&self, origin: &str) -> bool {
        Origin::parse(origin).is_some_and(|origin| self.origins.contains(&origin))
    }
}

/// `text` parsed as an entry of a list. A `*` would look like a wildcard and match nothing.
fn entry<T>(
    text: &str,
    parse: impl Fn(&str) -> Option<T>,
    error: impl Fn(String) -> ConfigError,
) -> Result<T, ConfigError> {
    if text.contains('*') {
        return Err(error(text.to_string()));
    }
    parse(text).ok_or_else(|| error(text.to_string()))
}

/// An entry of [`HttpConfig`] that could never match a request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// Not a host name or address with an optional port.
    #[error("invalid host {0:?}: give a name or address, with a port if only that one is allowed")]
    InvalidHost(String),

    /// Not a scheme and a host with an optional port.
    #[error(
        "invalid origin {0:?}: give a scheme and a host with no path, as in https://a.example"
    )]
    InvalidOrigin(String),
}

/// A host in lower case, with the port if one is named.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HostName {
    name: String,
    port: Option<u16>,
}

impl HostName {
    fn parse(text: &str) -> Option<Self> {
        if text.contains('@') {
            return None;
        }
        let authority: Authority = text.parse().ok()?;
        let name = authority.host();
        if name.is_empty() {
            return None;
        }
        let port = match text.strip_prefix(name)? {
            "" => None,
            rest => Some(parse_port(rest.strip_prefix(':')?)?),
        };
        Some(Self {
            name: name.to_ascii_lowercase(),
            port,
        })
    }
}

/// Digits only: `u16::from_str` also takes a `+`.
fn parse_port(text: &str) -> Option<u16> {
    if text.bytes().all(|byte| byte.is_ascii_digit()) {
        text.parse().ok()
    } else {
        None
    }
}

/// A scheme and host in lower case, with the port unless it is the scheme's default.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Origin {
    scheme: String,
    host: HostName,
}

impl Origin {
    fn parse(text: &str) -> Option<Self> {
        let (scheme, host) = text.split_once("://")?;
        let valid = scheme.starts_with(|first: char| first.is_ascii_alphabetic())
            && scheme
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte));
        if !valid {
            return None;
        }
        let scheme = scheme.to_ascii_lowercase();
        let mut host = HostName::parse(host)?;
        let default_port = match scheme.as_str() {
            "http" => Some(80),
            "https" => Some(443),
            _ => None,
        };
        if host.port == default_port {
            host.port = None;
        }
        Some(Self { scheme, host })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_allows_every_loopback_name_on_any_port() {
        let config = HttpConfig::default();
        assert_eq!(config.hosts.len(), LOOPBACK_HOSTS.len());
        for host in LOOPBACK_HOSTS {
            assert!(config.allows_host(host), "{host}");
            assert!(config.allows_host(&format!("{host}:3000")), "{host}");
        }
        assert!(config.origins.is_empty());
        assert_eq!(config.max_blocking(), 8);
    }

    #[test]
    fn a_host_entry_that_could_never_match_is_an_error() {
        for host in [
            "",
            "http://localhost",
            "localhost/",
            "localhost/api",
            "me@localhost",
            "localhost:",
            "localhost:+80",
            "localhost:99999",
            ":80",
            "::1",
            "*",
            "*.example.com",
            "local host",
        ] {
            let error = HttpConfig::default().with_hosts([host]).unwrap_err();
            assert_eq!(error, ConfigError::InvalidHost(host.to_string()));
        }
    }

    #[test]
    fn an_origin_entry_that_could_never_match_is_an_error() {
        for origin in [
            "",
            "null",
            "localhost:3000",
            "http://",
            "://localhost",
            "http://localhost/",
            "http://localhost/app",
            "http://localhost?a=b",
            "http://me@localhost",
            "http://localhost:x",
            "https://*.example.com",
            "1http://localhost",
        ] {
            let error = HttpConfig::default().with_origins([origin]).unwrap_err();
            assert_eq!(error, ConfigError::InvalidOrigin(origin.to_string()));
        }
    }
}
