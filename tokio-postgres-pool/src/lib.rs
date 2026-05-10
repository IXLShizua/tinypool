use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};

pub use pool::Pool;
use pool::{
    AcquireConnectionError, ConnectionPool, ConnectionSource, ConnectionState, PooledConnection,
};
use tokio::task;

#[derive(Clone)]
pub struct TokioPostgresPool {
    engine: Arc<ConnectionPool<PostgresConnectionSource>>,
}

impl TokioPostgresPool {
    pub fn new(size: usize, config: tokio_postgres::Config) -> TokioPostgresPool {
        let source = PostgresConnectionSource { config };
        TokioPostgresPool {
            engine: Arc::new(ConnectionPool::new(size, source)),
        }
    }
}

impl Pool for TokioPostgresPool {
    type Connection = PostgresConnection;
    type Error = tokio_postgres::Error;

    async fn acquire(&self) -> Result<Self::Connection, AcquireConnectionError<Self::Error>> {
        let engine = self.engine.clone();
        let conn = self.engine.acquire().await?;

        Ok(PostgresConnection {
            internal: Some(conn),
            pool_engine: Some(engine),
        })
    }
}

struct PostgresConnectionSource {
    config: tokio_postgres::Config,
}

impl ConnectionSource for PostgresConnectionSource {
    type Connection = InternalPostgresConnection;
    type Error = tokio_postgres::Error;

    async fn acquire(&self) -> Result<Self::Connection, Self::Error> {
        let (client, connection) = self.config.connect(tokio_postgres::NoTls).await?;
        let connection_handle = tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(InternalPostgresConnection {
            client,
            connection_handle,
        })
    }
}

pub struct PostgresConnection {
    internal: Option<InternalPostgresConnection>,
    pool_engine: Option<Arc<ConnectionPool<PostgresConnectionSource>>>,
}

impl Deref for PostgresConnection {
    type Target = tokio_postgres::Client;

    fn deref(&self) -> &Self::Target {
        self.internal.as_ref().map(|v| &v.client).unwrap()
    }
}

impl DerefMut for PostgresConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.internal.as_mut().map(|v| &mut v.client).unwrap()
    }
}

impl Drop for PostgresConnection {
    fn drop(&mut self) {
        let conn = self.internal.take().unwrap();
        let handle = self.pool_engine.take().unwrap();
        handle.release(conn);
    }
}

struct InternalPostgresConnection {
    client: tokio_postgres::Client,
    connection_handle: task::JoinHandle<()>,
}

impl PooledConnection for InternalPostgresConnection {
    fn state(&self) -> ConnectionState {
        match self.client.is_closed() || self.connection_handle.is_finished() {
            true => ConnectionState::Closed,
            false => ConnectionState::Opened,
        }
    }

    async fn cleanup(&self) -> bool {
        let _ = self.client.batch_execute("ROLLBACK").await;
        self.client.batch_execute("DISCARD ALL").await.is_ok()
    }
}
