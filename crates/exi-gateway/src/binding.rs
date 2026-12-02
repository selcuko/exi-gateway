use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use thiserror::Error;
use tokio::net::TcpListener;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrivateServiceBinding {
    address: SocketAddr,
}

#[derive(Debug, Error)]
pub enum ServiceBindingError {
    #[error(
        "EXI service address must be a container wildcard, loopback, RFC1918, unique-local IPv6, or tailnet"
    )]
    PublicAddress,
    #[error("failed to bind private EXI service at {address}: {source}")]
    Bind {
        address: SocketAddr,
        #[source]
        source: io::Error,
    },
}

pub struct BoundPrivateService {
    listener: TcpListener,
    policy: PrivateServiceBinding,
}

impl PrivateServiceBinding {
    pub fn private(address: SocketAddr) -> Result<Self, ServiceBindingError> {
        validate_private_address(address.ip())?;
        Ok(Self { address })
    }

    #[must_use]
    pub const fn address(self) -> SocketAddr {
        self.address
    }

    pub async fn bind(self) -> Result<BoundPrivateService, ServiceBindingError> {
        let listener =
            TcpListener::bind(self.address)
                .await
                .map_err(|source| ServiceBindingError::Bind {
                    address: self.address,
                    source,
                })?;
        Ok(BoundPrivateService {
            listener,
            policy: self,
        })
    }
}

impl BoundPrivateService {
    pub fn local_addr(&self) -> Result<SocketAddr, io::Error> {
        self.listener.local_addr()
    }

    #[must_use]
    pub const fn policy(&self) -> PrivateServiceBinding {
        self.policy
    }

    #[must_use]
    pub fn into_parts(self) -> (TcpListener, PrivateServiceBinding) {
        (self.listener, self.policy)
    }
}

pub(crate) fn validate_private_address(address: IpAddr) -> Result<(), ServiceBindingError> {
    if is_private_service_ip(address) {
        Ok(())
    } else {
        Err(ServiceBindingError::PublicAddress)
    }
}

pub(crate) const fn is_private_service_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_private_ipv4(address),
        IpAddr::V6(address) => is_private_ipv6(address),
    }
}

const fn is_private_ipv4(address: Ipv4Addr) -> bool {
    let [first, second, _, _] = address.octets();
    address.is_unspecified()
        || address.is_loopback()
        || address.is_private()
        || (first == 100 && second >= 64 && second <= 127)
}

const fn is_private_ipv6(address: Ipv6Addr) -> bool {
    let first = address.octets()[0];
    address.is_unspecified() || address.is_loopback() || first & 0xfe == 0xfc
}
