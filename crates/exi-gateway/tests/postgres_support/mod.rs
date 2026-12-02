use std::ffi::OsString;
use std::future::Future;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use tokio_postgres::{Client, NoTls};

pub mod bybit;
pub mod service;

// Cases are serialized because FactStore reads the process-wide DATABASE_URL.
// The cluster itself is not: it starts once per test binary, so initdb is paid
// once rather than once per case. A case gets a database of its own, empty,
// and EXI's first connection to it builds the schema through EXI's own
// migrations. A case that judges EXI against the schema an earlier deployment
// created gets a clone of a template built from its recording, made once per
// cluster. Nothing another case wrote can reach a case's database.
static ENV: Mutex<()> = Mutex::new(());
static CLUSTER: Mutex<Option<Shared>> = Mutex::new(None);

/// The `exi` schema an earlier deployment created before EXI owned its
/// migrations, as `pg_dump --schema-only --schema=exi --no-owner
/// --no-privileges` recorded it.
const ADOPTED_SCHEMA: &str = include_str!("../fixtures/adopted-schema.sql");
const ADOPTED_SCHEMA_TEMPLATE: &str = "adopted_schema_template";
// The cluster listens on a Unix socket in its own directory and on no TCP
// port, so no other socket can take its address before it starts or restarts.
// The port only names the socket file.
const PORT: u16 = 5432;
// The longest Unix socket path macOS accepts; Linux accepts more.
const SOCKET_PATH_LIMIT_BYTES: usize = 103;

struct Shared {
    cluster: Arc<Cluster>,
    active: usize,
}

/// A case on an empty database; `DATABASE_URL` names it.
pub fn run<F: Future<Output = ()>>(case: impl FnOnce(Arc<Postgres>) -> F) {
    serve(|cluster| {
        let postgres = Arc::new(Postgres::new(cluster, Start::Empty));
        (postgres.url(), case(postgres))
    });
}

/// A case on a database that holds the adopted schema; `DATABASE_URL` names
/// it.
pub fn run_on_adopted_schema<F: Future<Output = ()>>(case: impl FnOnce(Arc<Postgres>) -> F) {
    serve(|cluster| {
        let postgres = Arc::new(Postgres::new(cluster, Start::AdoptedSchema));
        (postgres.url(), case(postgres))
    });
}

/// A case on an empty database, which `DATABASE_URL` names, beside a database
/// that holds the adopted schema.
pub fn run_beside_adopted_schema<F: Future<Output = ()>>(
    case: impl FnOnce(Arc<Postgres>, Arc<Postgres>) -> F,
) {
    serve(|cluster| {
        let postgres = Arc::new(Postgres::new(cluster, Start::Empty));
        let adopted = Arc::new(Postgres::new(cluster, Start::AdoptedSchema));
        (postgres.url(), case(postgres, adopted))
    });
}

#[derive(Clone, Copy)]
enum Start {
    Empty,
    AdoptedSchema,
}

fn serve<F: Future<Output = ()>>(case: impl FnOnce(&Arc<Cluster>) -> (String, F)) {
    let lease = Lease::acquire();
    let _serial = ENV.lock().unwrap_or_else(PoisonError::into_inner);
    // A clone reads the template's files, so it runs while no case can
    // restart the cluster this case is about to use.
    let (url, case) = case(&lease.cluster);
    let _url = DatabaseUrl::set(&url);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create the test runtime")
        .block_on(case);
}

/// Keeps the shared cluster alive while a case runs and retires it when the
/// last case that started finishes.
struct Lease {
    cluster: Arc<Cluster>,
}

impl Lease {
    fn acquire() -> Self {
        let mut shared = CLUSTER.lock().unwrap_or_else(PoisonError::into_inner);
        let shared = shared.get_or_insert_with(|| Shared {
            cluster: Arc::new(Cluster::start()),
            active: 0,
        });
        shared.active += 1;
        Self {
            cluster: Arc::clone(&shared.cluster),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut shared = CLUSTER.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(current) = shared.as_mut() else {
            return;
        };
        current.active -= 1;
        if current.active == 0 {
            // The last Postgres handle was dropped before its lease, so this
            // removes the cluster and every database in it.
            drop(shared.take());
        }
    }
}

/// One disposable Postgres 16 cluster.
struct Cluster {
    root: PathBuf,
    binaries: PathBuf,
    /// Set once the adopted schema's template database is built.
    adopted_schema: OnceLock<()>,
}

impl Cluster {
    fn start() -> Self {
        // EXI_POSTGRES_BIN names the Postgres 16 binary directory. Without it,
        // Homebrew's Postgres 16 on macOS, else the Debian package's.
        let binaries = if let Some(path) = std::env::var_os("EXI_POSTGRES_BIN") {
            PathBuf::from(path)
        } else if cfg!(target_os = "macos") {
            let output = Command::new("brew")
                .args(["--prefix", "postgresql@16"])
                .output()
                .expect("find Postgres 16 through Homebrew");
            assert!(output.status.success(), "Homebrew must provide Postgres 16");
            PathBuf::from(String::from_utf8(output.stdout).unwrap().trim()).join("bin")
        } else {
            PathBuf::from("/usr/lib/postgresql/16/bin")
        };
        let version = Command::new(binaries.join("postgres"))
            .arg("--version")
            .output()
            .expect("Postgres 16 binaries must be installed");
        assert!(
            String::from_utf8_lossy(&version.stdout).starts_with("postgres (PostgreSQL) 16."),
            "the persistence tests require Postgres 16"
        );
        // The short name keeps the socket path within the limit under a job's
        // temporary directory.
        let root = std::env::temp_dir().join(format!(
            "exi-pg-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        ));
        let socket = root.join(format!(".s.PGSQL.{PORT}"));
        assert!(
            socket.as_os_str().len() <= SOCKET_PATH_LIMIT_BYTES,
            "the Postgres socket path {} is longer than {SOCKET_PATH_LIMIT_BYTES} bytes; set TMPDIR to a shorter directory",
            socket.display()
        );
        std::fs::create_dir(&root).unwrap();
        let cluster = Self {
            root,
            binaries,
            adopted_schema: OnceLock::new(),
        };
        checked(
            Command::new(cluster.binaries.join("initdb"))
                .arg("-D")
                .arg(cluster.root.join("data"))
                .args([
                    "-U",
                    "postgres",
                    "--auth=trust",
                    "--no-locale",
                    "--encoding=UTF8",
                ]),
            "initialize the disposable Postgres cluster",
        );
        cluster.start_server();
        cluster
    }

    /// The template database that holds the adopted schema, built on first
    /// use.
    fn adopted_schema_template(&self) -> &'static str {
        self.adopted_schema.get_or_init(|| {
            self.create_database(
                "create the adopted schema's template database",
                ADOPTED_SCHEMA_TEMPLATE,
                None,
            );
            self.execute(
                "build the adopted schema in its template database",
                ADOPTED_SCHEMA_TEMPLATE,
                ADOPTED_SCHEMA,
            );
        });
        ADOPTED_SCHEMA_TEMPLATE
    }

    fn url(&self, database: &str) -> String {
        format!(
            "postgresql://postgres@/{database}?host={}&port={PORT}",
            self.root.display()
        )
    }

    /// Creates a database through the running cluster's SQL interface. The
    /// toolchain provides the server binaries this fixture starts; no client
    /// program is needed to create or clone a database.
    fn create_database(&self, action: &str, database: &str, template: Option<&str>) {
        let mut statement = format!("CREATE DATABASE \"{database}\"");
        if let Some(template) = template {
            statement.push_str(&format!(" TEMPLATE \"{template}\""));
        }
        self.execute(action, "postgres", &statement);
    }

    /// Runs `statements` in a session of its own on `database`. The session
    /// ends before this returns, so a template it built can be cloned.
    fn execute(&self, action: &str, database: &str, statements: &str) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create the setup session's runtime");
        runtime.block_on(async {
            let (client, connection) = tokio_postgres::connect(&self.url(database), NoTls)
                .await
                .unwrap_or_else(|error| panic!("{action}: {error}"));
            let connection = tokio::spawn(connection);
            client
                .batch_execute(statements)
                .await
                .unwrap_or_else(|error| panic!("{action}: {error}"));
            drop(client);
            connection
                .await
                .expect("the setup session's connection task ends")
                .unwrap_or_else(|error| panic!("{action}: {error}"));
        });
    }

    fn start_server(&self) {
        checked(
            self.control()
                .arg("-l")
                .arg(self.root.join("postgres.log"))
                .arg("-o")
                .arg(format!("-h '' -p {PORT} -k '{}'", self.root.display()))
                .args(["-w", "start"]),
            "start Postgres on its socket",
        );
    }

    fn control(&self) -> Command {
        let mut command = Command::new(self.binaries.join("pg_ctl"));
        command.arg("-D").arg(self.root.join("data"));
        command
    }

    fn restart(&self) {
        self.stop();
        self.start_server();
    }

    fn stop(&self) {
        checked(
            self.control().args(["-m", "immediate", "-w", "stop"]),
            "stop Postgres",
        );
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if self.root.join("data/postmaster.pid").exists() {
            let status = self
                .control()
                .args(["-m", "immediate", "-w", "stop"])
                .stdout(Stdio::null())
                .status()
                .expect("stop the disposable Postgres cluster");
            assert!(
                status.success(),
                "disposable Postgres must stop before removal"
            );
        }
        std::fs::remove_dir_all(&self.root).expect("remove the disposable cluster and logs");
    }
}

/// One case's own database: empty, or a clone of the adopted schema's template.
pub struct Postgres {
    cluster: Arc<Cluster>,
    database: String,
}

impl Postgres {
    fn new(cluster: &Arc<Cluster>, start: Start) -> Self {
        let template = match start {
            Start::Empty => None,
            Start::AdoptedSchema => Some(cluster.adopted_schema_template()),
        };
        let database = format!("exi_case_{}", uuid::Uuid::new_v4().simple());
        cluster.create_database("create the case's database", &database, template);
        Self {
            cluster: Arc::clone(cluster),
            database,
        }
    }

    pub fn url(&self) -> String {
        self.cluster.url(&self.database)
    }

    /// A session of the case's own, beside EXI's.
    pub async fn client(&self) -> Client {
        let (client, connection) = tokio_postgres::connect(&self.url(), NoTls)
            .await
            .expect("connect to the case's database");
        tokio::spawn(connection);
        client
    }

    pub fn restart(&self) {
        self.cluster.restart();
    }

    /// Stop the cluster until `start`: nothing answers on its socket.
    pub fn stop(&self) {
        self.cluster.stop();
    }

    pub fn start(&self) {
        self.cluster.start_server();
    }

    /// The cluster's server log so far. Cases are serialized, so what a case's
    /// own sessions log follows the length it read before them.
    pub fn server_log(&self) -> String {
        std::fs::read_to_string(self.cluster.root.join("postgres.log"))
            .expect("read the disposable cluster's server log")
    }
}

/// Keeps the process-wide DATABASE_URL on this case's database and restores
/// the value the test binary was launched with.
struct DatabaseUrl(Option<OsString>);

impl DatabaseUrl {
    fn set(url: &str) -> Self {
        let previous = std::env::var_os("DATABASE_URL");
        std::env::set_var("DATABASE_URL", url);
        Self(previous)
    }
}

impl Drop for DatabaseUrl {
    fn drop(&mut self) {
        match &self.0 {
            Some(url) => std::env::set_var("DATABASE_URL", url),
            None => std::env::remove_var("DATABASE_URL"),
        }
    }
}

fn checked(command: &mut Command, action: &str) {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{action}: {error}"));
    assert!(
        output.status.success(),
        "{action}: {}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}
