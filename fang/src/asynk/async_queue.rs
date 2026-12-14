#[cfg(test)]
mod async_queue_tests;

use crate::asynk::async_runnable::AsyncRunnable;
use crate::backend_sqlx::QueryParams;
use crate::backend_sqlx::SqlXQuery;
use crate::CronError;
use crate::FangTaskState;
use crate::Finish;
use crate::Scheduled::*;
use crate::Task;
use async_trait::async_trait;

use chrono::DateTime;
use chrono::Utc;
use cron::Schedule;
use sqlx::any::install_default_drivers;
#[cfg(any(
    feature = "asynk-postgres",
    feature = "asynk-mysql",
    feature = "asynk-sqlite"
))]
use sqlx::pool::PoolOptions;
use std::str::FromStr;
use thiserror::Error;
use typed_builder::TypedBuilder;
use url::Url;
use uuid::Uuid;

#[cfg(feature = "asynk-postgres")]
use sqlx::PgPool;
#[cfg(feature = "asynk-postgres")]
use sqlx::Postgres;

#[cfg(feature = "asynk-mysql")]
use sqlx::MySql;
#[cfg(feature = "asynk-mysql")]
use sqlx::MySqlPool;

#[cfg(feature = "asynk-sqlite")]
use sqlx::Sqlite;
#[cfg(feature = "asynk-sqlite")]
use sqlx::SqlitePool;

#[cfg(test)]
use self::async_queue_tests::test_asynk_queue;

pub const DEFAULT_TASK_TYPE: &str = "common";

#[derive(Debug, Error)]
pub enum AsyncQueueError {
    #[error(transparent)]
    SqlXError(#[from] sqlx::Error),
    #[error(transparent)]
    SerdeError(#[from] serde_json::Error),
    #[error(transparent)]
    DatabaseUrlParseError(#[from] url::ParseError),
    #[error(transparent)]
    CronError(#[from] CronError),
    #[error("returned invalid result (expected {expected:?}, found {found:?})")]
    ResultError { expected: u64, found: u64 },
    #[error(
        "AsyncQueue is not connected :( , call connect() method first and then perform operations"
    )]
    NotConnectedError,
    #[error("AsyncQueue generic does not correspond to uri BackendSqlX")]
    ConnectionError,
    #[error("Can not convert `std::time::Duration` to `chrono::Duration`")]
    TimeError,
    #[error("Can not perform this operation if task is not uniq, please check its definition in impl AsyncRunnable")]
    TaskNotUniqError,
}

impl From<cron::error::Error> for AsyncQueueError {
    fn from(error: cron::error::Error) -> Self {
        AsyncQueueError::CronError(CronError::LibraryError(error))
    }
}

/// This trait defines operations for an asynchronous queue.
/// This is implemented by the `AsyncQueue` struct which uses internally a `AnyPool` of `sqlx` to connect to the database.

#[async_trait]
pub trait AsyncQueueable: Send + Sync {
    /// This method should retrieve one task of the `task_type` type. If `task_type` is `None` it will try to
    /// fetch a task of the type `common`. After fetching it should update the state of the task to
    /// `FangTaskState::InProgress`.
    ///
    /// With a `lease`, it also retrieves a `FangTaskState::InProgress` task whose lease wasn't refreshed
    /// for that long, because its worker stopped, and counts the claim as a retry.
    async fn fetch_and_touch_task(
        &self,
        task_type: Option<String>,
        lease: Option<std::time::Duration>,
    ) -> Result<Option<Task>, AsyncQueueError>;

    /// Restarts the lease of a `FangTaskState::InProgress` task, so no other worker claims it while it runs.
    async fn refresh_lease(&self, task: &Task) -> Result<(), AsyncQueueError>;

    /// Enqueue a task to the queue, The task will be executed as soon as possible by the worker of the same type
    /// created by an AsyncWorkerPool.
    async fn insert_task(&self, task: &dyn AsyncRunnable) -> Result<Task, AsyncQueueError>;

    /// The method will remove all tasks from the queue
    async fn remove_all_tasks(&self) -> Result<u64, AsyncQueueError>;

    /// Remove all tasks that are scheduled in the future.
    async fn remove_all_scheduled_tasks(&self) -> Result<u64, AsyncQueueError>;

    /// Remove a task by its id.
    async fn remove_task(&self, id: &Uuid) -> Result<u64, AsyncQueueError>;

    /// Remove a task by its metadata (struct fields values)
    async fn remove_task_by_metadata(
        &self,
        task: &dyn AsyncRunnable,
    ) -> Result<u64, AsyncQueueError>;

    /// Removes all tasks that have the specified `task_type`.
    async fn remove_tasks_type(&self, task_type: &str) -> Result<u64, AsyncQueueError>;

    /// Retrieve a task from storage by its `id`.
    async fn find_task_by_id(&self, id: &Uuid) -> Result<Task, AsyncQueueError>;

    /// Update the state field of the specified task
    /// See the `FangTaskState` enum for possible states.
    async fn update_task_state(
        &self,
        task: &Task,
        state: FangTaskState,
    ) -> Result<Task, AsyncQueueError>;

    /// Update the state of a task to `FangTaskState::Failed` and set an error_message.
    async fn fail_task(&self, task: &Task, error_message: &str) -> Result<Task, AsyncQueueError>;

    /// Schedule a task.
    async fn schedule_task(&self, task: &dyn AsyncRunnable) -> Result<Task, AsyncQueueError>;

    async fn schedule_retry(
        &self,
        task: &Task,
        backoff_seconds: u32,
        error: &str,
    ) -> Result<Task, AsyncQueueError>;

    /// Finishes a run of `task` as `finish` says and, with `next`, schedules it like `schedule_task`.
    ///
    /// This default makes the two calls separately. `AsyncQueue` makes them in one transaction, so a run
    /// is never finished without its next run scheduled.
    async fn finish_task(
        &self,
        task: &Task,
        finish: Finish<'_>,
        next: Option<&dyn AsyncRunnable>,
    ) -> Result<(), AsyncQueueError> {
        match finish {
            Finish::Finished => {
                self.update_task_state(task, FangTaskState::Finished)
                    .await?;
            }
            Finish::Failed { error_message } => {
                self.fail_task(task, error_message).await?;
            }
            Finish::Retried {
                backoff_seconds,
                error_message,
            } => {
                self.schedule_retry(task, backoff_seconds, error_message)
                    .await?;
            }
            Finish::Removed => {
                self.remove_task(&task.id).await?;
            }
        }

        if let Some(next) = next {
            self.schedule_task(next).await?;
        }

        Ok(())
    }
}

/// An async queue that can be used to enqueue tasks.
/// It uses a PostgreSQL storage. It must be connected to perform any operation.
/// To connect an `AsyncQueue` to PostgreSQL database call the `connect` method.
/// A Queue can be created with the TypedBuilder.
///
/// ```
/// let mut queue = AsyncQueue::builder()
///   .uri("postgres://postgres:postgres@localhost/fang")
///   .max_pool_size(max_pool_size)
///   .build();
/// ```
#[derive(Debug, Clone)]
pub(crate) enum InternalPool {
    #[cfg(feature = "asynk-postgres")]
    Pg(PgPool),
    #[cfg(feature = "asynk-mysql")]
    MySql(MySqlPool),
    #[cfg(feature = "asynk-sqlite")]
    Sqlite(SqlitePool),
    NoBackend,
}

impl InternalPool {
    #[cfg(feature = "asynk-postgres")]
    pub(crate) fn unwrap_pg_pool(&self) -> &PgPool {
        match self {
            InternalPool::Pg(pool) => pool,
            #[allow(unreachable_patterns)]
            _ => panic!("Not a PgPool!"),
        }
    }

    #[cfg(feature = "asynk-mysql")]
    pub(crate) fn unwrap_mysql_pool(&self) -> &MySqlPool {
        match self {
            InternalPool::MySql(pool) => pool,
            #[allow(unreachable_patterns)]
            _ => panic!("Not a MySqlPool!"),
        }
    }

    #[cfg(feature = "asynk-sqlite")]
    pub(crate) fn unwrap_sqlite_pool(&self) -> &SqlitePool {
        match self {
            InternalPool::Sqlite(pool) => pool,
            #[allow(unreachable_patterns)]
            _ => panic!("Not a SqlitePool!"),
        }
    }

    pub(crate) fn backend(&self) -> Result<BackendSqlX, AsyncQueueError> {
        match *self {
            #[cfg(feature = "asynk-postgres")]
            InternalPool::Pg(_) => Ok(BackendSqlX::Pg),
            #[cfg(feature = "asynk-mysql")]
            InternalPool::MySql(_) => Ok(BackendSqlX::MySql),
            #[cfg(feature = "asynk-sqlite")]
            InternalPool::Sqlite(_) => Ok(BackendSqlX::Sqlite),
            InternalPool::NoBackend => Err(AsyncQueueError::NotConnectedError),
        }
    }
}

#[derive(TypedBuilder, Debug, Clone)]
pub struct AsyncQueue {
    #[builder(default=InternalPool::NoBackend, setter(skip))]
    pool: InternalPool,
    #[builder(setter(into))]
    uri: String,
    #[builder(setter(into))]
    max_pool_size: u32,
    #[builder(default = false, setter(skip))]
    connected: bool,
}

#[cfg(test)]
use tokio::sync::Mutex;

#[cfg(all(test, feature = "asynk-postgres"))]
static ASYNC_QUEUE_POSTGRES_TEST_COUNTER: Mutex<u32> = Mutex::const_new(0);

#[cfg(all(test, feature = "asynk-sqlite"))]
static ASYNC_QUEUE_SQLITE_TEST_COUNTER: Mutex<u32> = Mutex::const_new(0);

#[cfg(all(test, feature = "asynk-mysql"))]
static ASYNC_QUEUE_MYSQL_TEST_COUNTER: Mutex<u32> = Mutex::const_new(0);

#[cfg(test)]
use sqlx::Executor;

#[cfg(all(test, feature = "asynk-sqlite"))]
use std::path::Path;

#[cfg(test)]
use std::env;

use super::backend_sqlx::BackendSqlX;

async fn get_pool(uri: &Url, max_connections: u32) -> Result<InternalPool, AsyncQueueError> {
    match uri.scheme() {
        // https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING-URIS
        #[cfg(feature = "asynk-postgres")]
        "postgres" | "postgresql" => {
            let pool = PoolOptions::<Postgres>::new()
                .max_connections(max_connections)
                .connect(uri.as_str())
                .await?;

            Ok(InternalPool::Pg(pool))
        }
        #[cfg(feature = "asynk-mysql")]
        // https://dev.mysql.com/doc/refman/9.7/en/connecting-using-uri-or-key-value-pairs.html
        "mysql" | "mysqlx" => {
            let pool = PoolOptions::<MySql>::new()
                .max_connections(max_connections)
                .connect(uri.as_str())
                .await?;

            Ok(InternalPool::MySql(pool))
        }
        #[cfg(feature = "asynk-sqlite")]
        "sqlite" => {
            let pool = PoolOptions::<Sqlite>::new()
                .max_connections(max_connections)
                .connect(uri.as_str())
                .await?;

            Ok(InternalPool::Sqlite(pool))
        }
        _ => Err(AsyncQueueError::ConnectionError),
    }
}

impl AsyncQueue {
    /// Check if the connection with db is established
    pub fn check_if_connection(&self) -> Result<(), AsyncQueueError> {
        if self.connected {
            Ok(())
        } else {
            Err(AsyncQueueError::NotConnectedError)
        }
    }

    /// Connect to the db if not connected
    pub async fn connect(&mut self) -> Result<(), AsyncQueueError> {
        install_default_drivers();

        let database_url = Url::parse(&self.uri).map_err(AsyncQueueError::DatabaseUrlParseError)?;

        let pool = get_pool(&database_url, self.max_pool_size).await?;

        self.pool = pool;
        self.connected = true;
        Ok(())
    }

    async fn fetch_and_touch_task_query(
        pool: &InternalPool,
        backend: &BackendSqlX,
        task_type: Option<String>,
        lease: Option<std::time::Duration>,
    ) -> Result<Option<Task>, AsyncQueueError> {
        let task_type = match task_type {
            Some(passed_task_type) => passed_task_type,
            None => DEFAULT_TASK_TYPE.to_string(),
        };

        let lease = lease
            .map(chrono::Duration::from_std)
            .transpose()
            .map_err(|_| AsyncQueueError::TimeError)?;

        let query_params = QueryParams::builder()
            .task_type(&task_type)
            .lease(lease)
            .build();

        let task = backend
            .execute_query(SqlXQuery::FetchAndTouchTask, pool, query_params)
            .await?
            .unwrap_maybe_task();

        Ok(task)
    }

    async fn insert_task_query(
        pool: &InternalPool,
        backend: &BackendSqlX,
        metadata: &serde_json::Value,
        task_type: &str,
        scheduled_at: &DateTime<Utc>,
    ) -> Result<Task, AsyncQueueError> {
        let query_params = QueryParams::builder()
            .metadata(metadata)
            .task_type(task_type)
            .scheduled_at(scheduled_at)
            .build();

        let task = backend
            .execute_query(SqlXQuery::InsertTask, pool, query_params)
            .await?
            .unwrap_task();

        Ok(task)
    }

    async fn insert_task_if_not_exist_query(
        pool: &InternalPool,
        backend: &BackendSqlX,
        metadata: &serde_json::Value,
        task_type: &str,
        scheduled_at: &DateTime<Utc>,
    ) -> Result<Task, AsyncQueueError> {
        let query_params = QueryParams::builder()
            .metadata(metadata)
            .task_type(task_type)
            .scheduled_at(scheduled_at)
            .build();

        let task = backend
            .execute_query(SqlXQuery::InsertTaskIfNotExists, pool, query_params)
            .await?
            .unwrap_task();

        Ok(task)
    }

    /// When a task's next run is due, by its `cron`
    fn scheduled_at(task: &dyn AsyncRunnable) -> Result<DateTime<Utc>, AsyncQueueError> {
        match task.cron() {
            Some(CronPattern(cron_pattern)) => Schedule::from_str(&cron_pattern)?
                .upcoming(Utc)
                .next()
                .ok_or(AsyncQueueError::CronError(CronError::NoTimestampsError)),
            Some(ScheduleOnce(datetime)) => Ok(datetime),
            None => Err(AsyncQueueError::CronError(
                CronError::TaskNotSchedulableError,
            )),
        }
    }

    async fn schedule_task_query(
        pool: &InternalPool,
        backend: &BackendSqlX,
        task: &dyn AsyncRunnable,
    ) -> Result<Task, AsyncQueueError> {
        let metadata = serde_json::to_value(task)?;

        let scheduled_at = Self::scheduled_at(task)?;

        let task: Task = if !task.uniq() {
            Self::insert_task_query(pool, backend, &metadata, &task.task_type(), &scheduled_at)
                .await?
        } else {
            Self::insert_task_if_not_exist_query(
                pool,
                backend,
                &metadata,
                &task.task_type(),
                &scheduled_at,
            )
            .await?
        };
        Ok(task)
    }
}

#[async_trait]
impl AsyncQueueable for AsyncQueue {
    async fn find_task_by_id(&self, id: &Uuid) -> Result<Task, AsyncQueueError> {
        self.check_if_connection()?;
        let pool = &self.pool;

        let backend = pool.backend()?;

        let query_params = QueryParams::builder().uuid(id).build();

        let task = backend
            .execute_query(SqlXQuery::FindTaskById, pool, query_params)
            .await?
            .unwrap_task();

        Ok(task)
    }

    async fn fetch_and_touch_task(
        &self,
        task_type: Option<String>,
        lease: Option<std::time::Duration>,
    ) -> Result<Option<Task>, AsyncQueueError> {
        self.check_if_connection()?;
        // this unwrap is safe because we check if connection is established
        let pool = &self.pool;

        let backend = pool.backend()?;

        let task = Self::fetch_and_touch_task_query(pool, &backend, task_type, lease).await?;

        Ok(task)
    }

    async fn refresh_lease(&self, task: &Task) -> Result<(), AsyncQueueError> {
        self.check_if_connection()?;

        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder().uuid(&task.id).build();

        backend
            .execute_query(SqlXQuery::RefreshLease, pool, query_params)
            .await?;

        Ok(())
    }

    async fn insert_task(&self, task: &dyn AsyncRunnable) -> Result<Task, AsyncQueueError> {
        self.check_if_connection()?;
        // this unwrap is safe because we check if connection is established
        let pool = &self.pool;
        let backend = pool.backend()?;

        let metadata = serde_json::to_value(task)?;

        let task = if !task.uniq() {
            Self::insert_task_query(pool, &backend, &metadata, &task.task_type(), &Utc::now())
                .await?
        } else {
            Self::insert_task_if_not_exist_query(
                pool,
                &backend,
                &metadata,
                &task.task_type(),
                &Utc::now(),
            )
            .await?
        };

        Ok(task)
    }

    async fn schedule_task(&self, task: &dyn AsyncRunnable) -> Result<Task, AsyncQueueError> {
        self.check_if_connection()?;
        // this unwrap is safe because we check if connection is established
        let pool = &self.pool;
        let backend = pool.backend()?;

        let task = Self::schedule_task_query(pool, &backend, task).await?;

        Ok(task)
    }

    async fn remove_all_tasks(&self) -> Result<u64, AsyncQueueError> {
        self.check_if_connection()?;
        // this unwrap is safe because we check if connection is established
        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder().build();

        let result = backend
            .execute_query(SqlXQuery::RemoveAllTask, pool, query_params)
            .await?
            .unwrap_u64();

        Ok(result)
    }

    async fn remove_all_scheduled_tasks(&self) -> Result<u64, AsyncQueueError> {
        self.check_if_connection()?;
        // this unwrap is safe because we check if connection is established
        let pool = &self.pool;

        let backend = pool.backend()?;

        let query_params = QueryParams::builder().build();

        let result = backend
            .execute_query(SqlXQuery::RemoveAllScheduledTask, pool, query_params)
            .await?
            .unwrap_u64();

        Ok(result)
    }

    async fn remove_task(&self, id: &Uuid) -> Result<u64, AsyncQueueError> {
        self.check_if_connection()?;
        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder().uuid(id).build();

        let result = backend
            .execute_query(SqlXQuery::RemoveTask, pool, query_params)
            .await?
            .unwrap_u64();

        Ok(result)
    }

    async fn remove_task_by_metadata(
        &self,
        task: &dyn AsyncRunnable,
    ) -> Result<u64, AsyncQueueError> {
        if task.uniq() {
            self.check_if_connection()?;
            let pool = &self.pool;
            let backend = pool.backend()?;

            let query_params = QueryParams::builder().runnable(task).build();

            let result = backend
                .execute_query(SqlXQuery::RemoveTaskByMetadata, pool, query_params)
                .await?
                .unwrap_u64();

            Ok(result)
        } else {
            Err(AsyncQueueError::TaskNotUniqError)
        }
    }

    async fn remove_tasks_type(&self, task_type: &str) -> Result<u64, AsyncQueueError> {
        self.check_if_connection()?;
        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder().task_type(task_type).build();

        let result = backend
            .execute_query(SqlXQuery::RemoveTaskType, pool, query_params)
            .await?
            .unwrap_u64();

        Ok(result)
    }

    async fn update_task_state(
        &self,
        task: &Task,
        state: FangTaskState,
    ) -> Result<Task, AsyncQueueError> {
        self.check_if_connection()?;
        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder().uuid(&task.id).state(state).build();

        let task = backend
            .execute_query(SqlXQuery::UpdateTaskState, pool, query_params)
            .await?
            .unwrap_task();

        Ok(task)
    }

    async fn fail_task(&self, task: &Task, error_message: &str) -> Result<Task, AsyncQueueError> {
        self.check_if_connection()?;
        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder()
            .error_message(error_message)
            .task(task)
            .build();

        let failed_task = backend
            .execute_query(SqlXQuery::FailTask, pool, query_params)
            .await?
            .unwrap_task();

        Ok(failed_task)
    }

    async fn schedule_retry(
        &self,
        task: &Task,
        backoff_seconds: u32,
        error: &str,
    ) -> Result<Task, AsyncQueueError> {
        self.check_if_connection()?;

        let pool = &self.pool;
        let backend = pool.backend()?;

        let query_params = QueryParams::builder()
            .backoff_seconds(backoff_seconds)
            .error_message(error)
            .task(task)
            .build();

        let failed_task = backend
            .execute_query(SqlXQuery::RetryTask, pool, query_params)
            .await?
            .unwrap_task();

        Ok(failed_task)
    }

    async fn finish_task(
        &self,
        task: &Task,
        finish: Finish<'_>,
        next: Option<&dyn AsyncRunnable>,
    ) -> Result<(), AsyncQueueError> {
        self.check_if_connection()?;

        let pool = &self.pool;
        let backend = pool.backend()?;

        let finish_query = match finish {
            Finish::Finished => (
                SqlXQuery::UpdateTaskState,
                QueryParams::builder()
                    .uuid(&task.id)
                    .state(FangTaskState::Finished)
                    .build(),
            ),
            Finish::Failed { error_message } => (
                SqlXQuery::FailTask,
                QueryParams::builder()
                    .error_message(error_message)
                    .task(task)
                    .build(),
            ),
            Finish::Retried {
                backoff_seconds,
                error_message,
            } => (
                SqlXQuery::RetryTask,
                QueryParams::builder()
                    .backoff_seconds(backoff_seconds)
                    .error_message(error_message)
                    .task(task)
                    .build(),
            ),
            Finish::Removed => (
                SqlXQuery::RemoveTask,
                QueryParams::builder().uuid(&task.id).build(),
            ),
        };

        let next = match next {
            Some(next) => Some((
                next,
                serde_json::to_value(next)?,
                next.task_type(),
                Self::scheduled_at(next)?,
            )),
            None => None,
        };

        let mut queries = vec![finish_query];

        if let Some((next, metadata, task_type, scheduled_at)) = &next {
            let insert_query = if next.uniq() {
                SqlXQuery::InsertTaskIfNotExists
            } else {
                SqlXQuery::InsertTask
            };

            queries.push((
                insert_query,
                QueryParams::builder()
                    .metadata(metadata)
                    .task_type(task_type)
                    .scheduled_at(scheduled_at)
                    .build(),
            ));
        }

        backend.execute_queries_in_transaction(queries, pool).await
    }
}

#[cfg(test)]
impl AsyncQueue {
    /// Another queue on the same DB, with its own pool of `max_pool_size` connections
    pub(crate) async fn with_max_pool_size(&self, max_pool_size: u32) -> Self {
        let mut queue = Self::builder()
            .uri(self.uri.clone())
            .max_pool_size(max_pool_size)
            .build();

        queue.connect().await.unwrap();
        queue
    }
}

#[cfg(test)]
impl AsyncQueue {
    /// Makes the DB refuse every new task, so a test can fail an insert inside a transaction
    pub(crate) async fn refuse_inserts(&self) {
        match &self.pool {
            #[cfg(feature = "asynk-postgres")]
            InternalPool::Pg(pool) => {
                pool.execute(
                    "CREATE FUNCTION refuse_insert() RETURNS trigger LANGUAGE plpgsql AS $$ \
                     BEGIN RAISE EXCEPTION 'insert refused'; END $$; \
                     CREATE TRIGGER refuse_insert BEFORE INSERT ON fang_tasks \
                     FOR EACH ROW EXECUTE FUNCTION refuse_insert();",
                )
                .await
                .unwrap();
            }
            #[cfg(feature = "asynk-mysql")]
            InternalPool::MySql(pool) => {
                pool.execute(
                    "CREATE TRIGGER refuse_insert BEFORE INSERT ON fang_tasks \
                     FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'insert refused'",
                )
                .await
                .unwrap();
            }
            #[cfg(feature = "asynk-sqlite")]
            InternalPool::Sqlite(pool) => {
                pool.execute(
                    "CREATE TRIGGER refuse_insert BEFORE INSERT ON fang_tasks \
                     BEGIN SELECT RAISE(ABORT, 'insert refused'); END",
                )
                .await
                .unwrap();
            }
            InternalPool::NoBackend => panic!("not connected"),
        }
    }
}

#[cfg(all(test, feature = "asynk-postgres"))]
impl AsyncQueue {
    /// Provides an AsyncQueue connected to its own DB
    pub async fn test_postgres() -> Self {
        dotenvy::dotenv().expect(".env file not found");
        let base_url = env::var("POSTGRES_BASE_URL").expect("Base URL for Postgres not found");
        let base_db = env::var("POSTGRES_DB").expect("Name for base Postgres DB not found");

        let mut res = Self::builder()
            .max_pool_size(1_u32)
            .uri(format!("{}/{}", base_url, base_db))
            .build();

        let mut new_number = ASYNC_QUEUE_POSTGRES_TEST_COUNTER.lock().await;
        res.connect().await.unwrap();

        let db_name = format!("async_queue_test_{}", *new_number);
        *new_number += 1;

        let create_query: &str = &format!("CREATE DATABASE {} WITH TEMPLATE fang;", db_name);
        let delete_query: &str = &format!("DROP DATABASE IF EXISTS {};", db_name);

        let mut conn = res.pool.unwrap_pg_pool().acquire().await.unwrap();

        log::info!("Deleting database {db_name} ...");
        conn.execute(delete_query).await.unwrap();

        log::info!("Creating database {db_name} ...");
        let expected_error: &str = &format!(
            "source database \"{}\" is being accessed by other users",
            base_db
        );
        while let Err(e) = conn.execute(create_query).await {
            if e.as_database_error().unwrap().message() != expected_error {
                panic!("{:?}", e);
            }
        }

        log::info!("Database {db_name} created !!");

        res.connected = false;
        res.pool = InternalPool::NoBackend;
        res.uri = format!("{}/{}", base_url, db_name);
        res.connect().await.unwrap();

        res
    }
}

#[cfg(all(test, feature = "asynk-sqlite"))]
impl AsyncQueue {
    /// Provides an AsyncQueue connected to its own DB
    pub async fn test_sqlite() -> Self {
        dotenvy::dotenv().expect(".env file not found");
        let tests_dir = env::var("SQLITE_TESTS_DIR").expect("Name for tests directory not found");
        let base_file = env::var("SQLITE_FILE").expect("Name for SQLite DB file not found");
        let sqlite_file = format!("../{}", base_file);

        let mut new_number = ASYNC_QUEUE_SQLITE_TEST_COUNTER.lock().await;

        let db_name = format!("../{}/async_queue_test_{}.db", tests_dir, *new_number);
        *new_number += 1;

        let path = Path::new(&db_name);

        if path.exists() {
            log::info!("Deleting database {db_name} ...");
            std::fs::remove_file(path).unwrap();
        }

        log::info!("Creating database {db_name} ...");
        std::fs::copy(sqlite_file, &db_name).unwrap();
        log::info!("Database {db_name} created !!");

        let mut res = Self::builder()
            .max_pool_size(1_u32)
            .uri(format!("sqlite://{}", db_name))
            .build();

        res.connect().await.expect("fail to connect");
        res
    }
}

#[cfg(all(test, feature = "asynk-mysql"))]
impl AsyncQueue {
    /// Provides an AsyncQueue connected to its own DB
    pub async fn test_mysql() -> Self {
        dotenvy::dotenv().expect(".env file not found");
        let base_url = env::var("MYSQL_BASE_URL").expect("Base URL for MySQL not found");
        let base_db = env::var("MYSQL_DB").expect("Name for base MySQL DB not found");

        let mut res = Self::builder()
            .max_pool_size(1_u32)
            .uri(format!("{}/{}", base_url, base_db))
            .build();

        let mut new_number = ASYNC_QUEUE_MYSQL_TEST_COUNTER.lock().await;
        res.connect().await.unwrap();

        let db_name = format!("async_queue_test_{}", *new_number);
        *new_number += 1;

        let create_query: &str = &format!(
            "CREATE DATABASE {}; CREATE TABLE {}.fang_tasks LIKE fang.fang_tasks;",
            db_name, db_name
        );

        let delete_query: &str = &format!("DROP DATABASE IF EXISTS {};", db_name);

        let mut conn = res.pool.unwrap_mysql_pool().acquire().await.unwrap();

        log::info!("Deleting database {db_name} ...");
        conn.execute(delete_query).await.unwrap();

        log::info!("Creating database {db_name} ...");
        let expected_error: &str = &format!(
            "source database \"{}\" is being accessed by other users",
            base_db
        );
        while let Err(e) = conn.execute(create_query).await {
            if e.as_database_error().unwrap().message() != expected_error {
                panic!("{:?}", e);
            }
        }

        log::info!("Database {db_name} created !!");

        res.connected = false;
        res.pool = InternalPool::NoBackend;
        res.uri = format!("{}/{}", base_url, db_name);
        res.connect().await.unwrap();

        res
    }
}

#[cfg(all(test, feature = "asynk-postgres"))]
test_asynk_queue! {postgres, crate::AsyncQueue,crate::AsyncQueue::test_postgres()}

#[cfg(all(test, feature = "asynk-sqlite"))]
test_asynk_queue! {sqlite, crate::AsyncQueue,crate::AsyncQueue::test_sqlite()}

#[cfg(all(test, feature = "asynk-mysql"))]
test_asynk_queue! {mysql, crate::AsyncQueue, crate::AsyncQueue::test_mysql()}
