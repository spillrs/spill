//! Egress policy, applied to numeric endpoints after resolution and before I/O.
pub(in crate::engine) use std::net::{IpAddr, SocketAddr};
use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr},
    sync::{Arc, OnceLock},
    time::Duration,
};
use url::Url;

pub(in crate::engine) fn canonical(address: SocketAddr) -> SocketAddr {
    match address {
        SocketAddr::V6(a) => a
            .ip()
            .to_ipv4_mapped()
            .map_or(address, |ip| SocketAddr::new(IpAddr::V4(ip), a.port())),
        _ => address,
    }
}

pub(in crate::engine) fn source(address: SocketAddr, allow_local: bool) -> bool {
    crate::http::source(address, allow_local)
}

fn http_client_with_family(
    allow_local_network: bool,
    family: Option<bool>,
) -> reqwest::ClientBuilder {
    let resolver = crate::http::resolver(allow_local_network, family);
    let builder = crate::http::client()
        .user_agent(crate::engine::identity::CLIENT_NAME)
        .referer(false)
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            let url = attempt.url();
            if attempt.previous().len() > 5 {
                return attempt.error("HTTP redirect limit");
            }
            if !matches!(url.scheme(), "http" | "https")
                || (url.scheme() == "http"
                    && attempt
                        .previous()
                        .last()
                        .is_some_and(|url| url.scheme() == "https"))
                || !http_destination_allowed(url, allow_local_network)
                || family.is_some_and(|ipv6| match url.host() {
                    Some(url::Host::Ipv4(_)) => ipv6,
                    Some(url::Host::Ipv6(ip)) => ip.to_ipv4_mapped().is_none() != ipv6,
                    _ => false,
                })
            {
                return attempt.error("HTTP redirect destination not allowed");
            }
            attempt.follow()
        }))
        .retry(reqwest::retry::never())
        .pool_idle_timeout(Duration::from_secs(90))
        .dns_resolver(resolver)
        .connect_timeout(crate::engine::profile::CONNECT_TIMEOUT);
    match family {
        Some(true) => builder.local_address(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
        Some(false) => builder.local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        None => builder,
    }
}

pub(in crate::engine) fn http_client(allow_local_network: bool) -> reqwest::ClientBuilder {
    http_client_with_family(allow_local_network, None)
}

#[derive(Clone)]
pub(in crate::engine) struct HttpClients(Arc<HttpClientsInner>);
struct HttpClientsInner {
    shared: reqwest::Client,
    allow_local_network: bool,
    v4: OnceLock<reqwest::Client>,
    v6: OnceLock<reqwest::Client>,
}
impl HttpClients {
    pub(in crate::engine) fn new(allow_local_network: bool) -> io::Result<Self> {
        let shared = http_client(allow_local_network)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self(Arc::new(HttpClientsInner {
            shared,
            allow_local_network,
            v4: OnceLock::new(),
            v6: OnceLock::new(),
        })))
    }
    pub(in crate::engine) fn shared(&self) -> &reqwest::Client {
        &self.0.shared
    }
    pub(in crate::engine) fn for_family(&self, ipv6: bool) -> io::Result<reqwest::Client> {
        let slot = if ipv6 { &self.0.v6 } else { &self.0.v4 };
        if let Some(client) = slot.get() {
            return Ok(client.clone());
        }
        let built = http_client_with_family(self.0.allow_local_network, Some(ipv6))
            .build()
            .map_err(io::Error::other)?;
        Ok(slot.get_or_init(|| built).clone())
    }
}
pub(in crate::engine) fn http_destination_allowed(url: &Url, allow_local_network: bool) -> bool {
    crate::http::destination_allowed(url, allow_local_network)
}

pub(in crate::engine) fn peer(mut address: SocketAddr, allow_local: bool) -> bool {
    // LSD learns the interface scope from the kernel for link-local IPv6 peers.
    if allow_local
        && let SocketAddr::V6(v6) = &mut address
        && v6.ip().is_unicast_link_local()
    {
        v6.set_scope_id(0);
    }
    source(address, allow_local) && (allow_local || address.port() >= 1024)
}

pub(in crate::engine) fn eligible(address: SocketAddr) -> bool {
    source(address, true)
        && match address.ip() {
            IpAddr::V6(ip) => ip.to_ipv4_mapped().is_none() && !ip.is_unicast_link_local(),
            _ => true,
        }
}

pub(in crate::engine) async fn resolve_dht(
    host: &str,
    port: u16,
    ipv6: bool,
    allow_local_network: bool,
) -> Option<SocketAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        let address = SocketAddr::new(ip, port);
        return (address.is_ipv6() == ipv6
            && super::dht::valid_address(address, false)
            && peer(address, allow_local_network))
        .then_some(address);
    }
    tokio::time::timeout(
        crate::engine::profile::DNS_TIMEOUT,
        tokio::net::lookup_host((host, port)),
    )
    .await
    .ok()?
    .ok()?
    .find(|a| {
        a.is_ipv6() == ipv6 && super::dht::valid_address(*a, false) && peer(*a, allow_local_network)
    })
}
