use std::{collections::VecDeque, fmt::Formatter};

use parking_lot::Mutex;
use tokio::sync::Semaphore;

pub trait Pool {
    type Connection;
    type Error: std::error::Error;

    fn acquire(
        &self,
    ) -> impl Future<Output = Result<Self::Connection, AcquireConnectionError<Self::Error>>>;
}

pub struct ConnectionPool<S>
where
    S: ConnectionSource,
{
    connections: Mutex<VecDeque<S::Connection>>,
    connections_limiter: Semaphore,
    source: S,
}

impl<S> ConnectionPool<S>
where
    S: ConnectionSource,
{
    pub fn new(size: usize, source: S) -> ConnectionPool<S> {
        ConnectionPool {
            connections: Mutex::new(VecDeque::with_capacity(size)),
            connections_limiter: Semaphore::new(size),
            source,
        }
    }

    pub async fn acquire(&self) -> Result<S::Connection, AcquireConnectionError<S::Error>> {
        let permit = self
            .connections_limiter
            .acquire()
            .await
            .expect("connections limit semaphore should not be closed");

        {
            // The lock is wrapped in the block to ensure the mutex doesn’t outlive the await call.
            // https://rust-lang.github.io/rust-clippy/rust-1.91.0/index.html#await_holding_lock
            if let Some(conn) = { self.connections.lock().pop_front() }
                && conn.state().is_opened()
                && conn.cleanup().await
            {
                permit.forget();
                return Ok(conn);
            }
        }

        match self.source.acquire().await {
            Ok(conn) => {
                permit.forget();
                Ok(conn)
            }
            Err(source) => Err(AcquireConnectionError(source)),
        }
    }

    pub fn release(&self, conn: S::Connection) {
        if conn.state().is_opened() {
            self.connections.lock().push_back(conn);
        }
        self.connections_limiter.add_permits(1);
    }
}

pub trait ConnectionSource: Send + Sync {
    type Connection: PooledConnection;
    type Error: std::error::Error;

    fn acquire(&self) -> impl Future<Output = Result<Self::Connection, Self::Error>>;
}

#[derive(Debug)]
pub struct AcquireConnectionError<E: std::error::Error>(E);

impl<E: std::error::Error> std::fmt::Display for AcquireConnectionError<E> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "failed to acquire connection, caused by: {:?}",
            self.0.source().unwrap()
        )
    }
}

impl<E: std::error::Error> std::error::Error for AcquireConnectionError<E> {}

pub trait PooledConnection: Send + Sync {
    fn state(&self) -> ConnectionState;

    fn cleanup(&self) -> impl Future<Output = bool>;
}

#[derive(Clone, PartialEq)]
pub enum ConnectionState {
    Opened,
    Closed,
}

impl ConnectionState {
    pub fn is_opened(&self) -> bool {
        matches!(self, ConnectionState::Opened)
    }
}