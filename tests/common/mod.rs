//! Shared helpers for the integration tests, which run against the ClickHouse instance from
//! `docker-compose.yml`.

#![allow(dead_code, unreachable_pub)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use laravel_rust_clickhouse::{ClickHouseConfig, ClickHouseManager, Connection, ConnectionConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The HTTP endpoint of the test server.
pub fn url() -> String {
    std::env::var("CLICKHOUSE_TEST_URL").unwrap_or_else(|_| "http://127.0.0.1:8123".to_owned())
}

/// The HTTPS endpoint of the test server. Its certificate names `localhost`.
pub fn tls_url() -> String {
    std::env::var("CLICKHOUSE_TEST_TLS_URL").unwrap_or_else(|_| "https://localhost:8443".to_owned())
}

/// The certificate authority `scripts/gen-test-certs.sh` generated.
pub fn ca_file() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("docker/clickhouse/certs/ca.crt")
}

/// A configuration whose default connection is the test server.
pub fn config() -> ClickHouseConfig {
    let mut config = ClickHouseConfig::default();
    config.add_connection("default", ConnectionConfig::new(url()));

    config
}

/// A manager whose default connection is the test server.
pub fn manager() -> ClickHouseManager {
    ClickHouseManager::new(&config())
}

/// A name no other test uses, such as `lrc_types_3f9a1c2b7d4e`.
pub fn unique(prefix: &str) -> String {
    let id = uuid::Uuid::new_v4().simple().to_string();

    format!("lrc_{prefix}_{}", &id[..12])
}

/// A database of its own for one test, dropped when the test calls [`Scratch::drop`].
pub struct Scratch {
    pub manager: ClickHouseManager,
    /// A handle bound to the scratch database.
    pub db: Connection,
    pub name: String,
}

impl Scratch {
    pub async fn new(prefix: &str) -> Self {
        Self::with_manager(manager(), prefix).await
    }

    pub async fn with_manager(manager: ClickHouseManager, prefix: &str) -> Self {
        let name = unique(prefix);
        let admin = manager
            .default_connection()
            .expect("the default connection is defined");
        admin
            .query("CREATE DATABASE {database:Identifier}")
            .ident("database", &name)
            .execute()
            .await
            .expect("the test server is running: start it with `docker compose up -d --wait`");

        Self {
            db: admin.with_database(&name),
            manager,
            name,
        }
    }

    pub async fn drop(self) {
        self.manager
            .default_connection()
            .unwrap()
            .query("DROP DATABASE IF EXISTS {database:Identifier} SYNC")
            .ident("database", &self.name)
            .execute()
            .await
            .expect("the scratch database can be dropped");
    }
}

/// A TCP proxy in front of the test server that can lose or delay the server's answers, to
/// reproduce what a broken network does to an insert.
pub struct Proxy {
    address: SocketAddr,
    drop_insert_answers: Arc<AtomicU32>,
    answer_delay_ms: Arc<AtomicU64>,
    inserts_seen: Arc<AtomicU32>,
}

impl Proxy {
    pub async fn start() -> Self {
        let upstream = url::Url::parse(&url()).unwrap();
        let upstream = format!(
            "{}:{}",
            upstream.host_str().unwrap(),
            upstream.port_or_known_default().unwrap()
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Self {
            address: listener.local_addr().unwrap(),
            drop_insert_answers: Arc::default(),
            answer_delay_ms: Arc::default(),
            inserts_seen: Arc::default(),
        };

        let (drops, delay, seen) = (
            Arc::clone(&proxy.drop_insert_answers),
            Arc::clone(&proxy.answer_delay_ms),
            Arc::clone(&proxy.inserts_seen),
        );
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = TcpStream::connect(&upstream).await else {
                    continue;
                };
                tokio::spawn(relay(
                    client,
                    server,
                    Arc::clone(&drops),
                    Arc::clone(&delay),
                    Arc::clone(&seen),
                ));
            }
        });

        proxy
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Forwards the next `count` inserts to the server, then closes the connection instead of
    /// passing the server's answer back.
    pub fn lose_answers_to_next_inserts(&self, count: u32) {
        self.drop_insert_answers.store(count, Ordering::SeqCst);
    }

    /// Holds every answer back for this long.
    pub fn delay_answers(&self, delay: Duration) {
        self.answer_delay_ms
            .store(delay.as_millis() as u64, Ordering::SeqCst);
    }

    /// How many `INSERT` requests have passed through.
    pub fn inserts_seen(&self) -> u32 {
        self.inserts_seen.load(Ordering::SeqCst)
    }
}

async fn relay(
    client: TcpStream,
    server: TcpStream,
    drops: Arc<AtomicU32>,
    delay: Arc<AtomicU64>,
    seen: Arc<AtomicU32>,
) {
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();
    let lose_answer = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let lose = Arc::clone(&lose_answer);
    let upstream = tokio::spawn(async move {
        let mut buffer = vec![0_u8; 64 * 1024];
        while let Ok(read) = client_read.read(&mut buffer).await {
            if read == 0 {
                break;
            }
            // The official client sends an insert's statement in the URL, so a request line
            // that carries one starts an insert.
            if buffer[..read]
                .windows(12)
                .any(|window| window == b"query=INSERT")
            {
                seen.fetch_add(1, Ordering::SeqCst);
                lose.store(take_one(&drops), Ordering::SeqCst);
            }
            if server_write.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
        let _ = server_write.shutdown().await;
    });

    let mut buffer = vec![0_u8; 64 * 1024];
    while let Ok(read) = server_read.read(&mut buffer).await {
        if read == 0 {
            break;
        }
        if lose_answer.load(Ordering::SeqCst) {
            // The server has answered, so it has finished the insert. The client never hears.
            break;
        }
        let delay = delay.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if client_write.write_all(&buffer[..read]).await.is_err() {
            break;
        }
    }

    upstream.abort();
}

/// Takes one from a counter, unless it's already zero.
fn take_one(counter: &AtomicU32) -> bool {
    let mut left = counter.load(Ordering::SeqCst);
    while left > 0 {
        match counter.compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(current) => left = current,
        }
    }

    false
}

/// An address nothing listens on, so connecting to it is refused.
pub async fn closed_port_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    format!("http://{address}")
}
