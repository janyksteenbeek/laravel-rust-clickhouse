//! The HTTP pool under the official client: TLS verification, the connect timeout and keep-alive.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use crate::config::{ConnectionConfig, TlsRoots};
use crate::error::{Error, Result};

const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// What makes two connections able to share one HTTP pool: everything about how sockets are
/// opened and verified, and nothing about who is asking or for which database.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TransportKey {
    roots: TlsRoots,
    ca_file: Option<PathBuf>,
    connect_timeout: Duration,
    pool_idle_timeout: Duration,
    pool_max_idle: usize,
}

impl TransportKey {
    pub(crate) fn of(config: &ConnectionConfig) -> Self {
        Self {
            roots: config.tls.roots,
            ca_file: config.tls.ca_file.clone(),
            connect_timeout: config.connect_timeout,
            pool_idle_timeout: config.pool_idle_timeout,
            pool_max_idle: config.pool_max_idle,
        }
    }

    /// Builds the official client on a new HTTP pool. The client has no URL, user or database
    /// yet: each connection clones it and adds its own, and the clones share the pool.
    pub(crate) fn build(&self) -> Result<clickhouse::Client> {
        let mut http = HttpConnector::new();
        http.set_keepalive(Some(TCP_KEEPALIVE));
        http.set_connect_timeout(Some(self.connect_timeout));
        http.set_nodelay(true);
        // The HTTPS connector decides by the URL's scheme, so the TCP connector accepts both.
        http.enforce_http(false);

        // The provider is named, never taken from the process default, so this works whichever
        // `rustls` providers the rest of the application links. It's *ring*, the provider the
        // framework itself installs, so an application carries one TLS library and not two.
        // `rustls` 0.23.48 deprecates it for lacking post-quantum key exchange.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| Error::config(format!("TLS can't be configured: {error}")))?
            .with_root_certificates(self.root_store()?)
            .with_no_client_auth();

        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);

        let pool = HyperClient::builder(TokioExecutor::new())
            .pool_idle_timeout(self.pool_idle_timeout)
            .pool_max_idle_per_host(self.pool_max_idle)
            .build(connector);

        Ok(clickhouse::Client::with_http_client(pool)
            .with_product_info(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION")))
    }

    fn root_store(&self) -> Result<RootCertStore> {
        let mut roots = RootCertStore::empty();

        match self.roots {
            TlsRoots::WebPki => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
            TlsRoots::Native => add_native_roots(&mut roots)?,
        }
        if let Some(path) = &self.ca_file {
            add_ca_file(&mut roots, path)?;
        }

        Ok(roots)
    }
}

fn add_ca_file(roots: &mut RootCertStore, path: &Path) -> Result<()> {
    let unreadable =
        |problem: String| Error::config(format!("the CA file `{}` {problem}", path.display()));

    let certificates = CertificateDer::pem_file_iter(path)
        .map_err(|error| unreadable(format!("can't be read ({error})")))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| unreadable(format!("isn't valid PEM ({error})")))?;
    if certificates.is_empty() {
        return Err(unreadable("holds no certificates".to_owned()));
    }
    for certificate in certificates {
        roots.add(certificate).map_err(|error| {
            unreadable(format!(
                "holds a certificate that can't be trusted ({error})"
            ))
        })?;
    }

    Ok(())
}

#[cfg(feature = "native-roots")]
fn add_native_roots(roots: &mut RootCertStore) -> Result<()> {
    let loaded = rustls_native_certs::load_native_certs();
    let (added, _ignored) = roots.add_parsable_certificates(loaded.certs);
    if added == 0 {
        return Err(Error::config(
            "the operating system's trust store holds no usable certificates",
        ));
    }

    Ok(())
}

#[cfg(not(feature = "native-roots"))]
fn add_native_roots(_roots: &mut RootCertStore) -> Result<()> {
    Err(Error::config(
        "the operating system's trust store needs the `native-roots` feature",
    ))
}

/// The official client's compression for a configured one.
pub(crate) fn compression(configured: crate::config::Compression) -> clickhouse::Compression {
    use crate::config::Compression;

    match configured {
        Compression::None => clickhouse::Compression::None,
        #[cfg(feature = "lz4")]
        Compression::Lz4 | Compression::Auto => clickhouse::Compression::Lz4,
        #[cfg(not(feature = "lz4"))]
        Compression::Lz4 | Compression::Auto => clickhouse::Compression::None,
        #[cfg(feature = "zstd")]
        Compression::Zstd(level) => clickhouse::Compression::Zstd(i32::from(level)),
        #[cfg(not(feature = "zstd"))]
        Compression::Zstd(_) => clickhouse::Compression::None,
    }
}
