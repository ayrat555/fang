use chrono::{DateTime, Utc};
use sha2::Digest;
use sha2::Sha256;
use {
    chrono::Duration, sqlx::any::AnyQueryResult, sqlx::Database, sqlx::Encode, sqlx::Executor,
    sqlx::FromRow, sqlx::IntoArguments, sqlx::Type,
};

use std::fmt::Debug;
use typed_builder::TypedBuilder;
use uuid::Uuid;

#[cfg(feature = "asynk-postgres")]
mod postgres;
#[cfg(feature = "asynk-postgres")]
use self::postgres::BackendSqlXPg;

#[cfg(feature = "asynk-sqlite")]
mod sqlite;
#[cfg(feature = "asynk-sqlite")]
use self::sqlite::BackendSqlXSQLite;
#[cfg(feature = "asynk-mysql")]
mod mysql;
#[cfg(feature = "asynk-mysql")]
use self::mysql::BackendSqlXMySQL;

#[derive(Debug, Clone)]
pub(crate) enum BackendSqlX {
    #[cfg(feature = "asynk-postgres")]
    Pg,

    #[cfg(feature = "asynk-sqlite")]
    Sqlite,

    #[cfg(feature = "asynk-mysql")]
    MySql,
}

#[derive(TypedBuilder, Clone)]
pub(crate) struct QueryParams<'a> {
    #[builder(default, setter(strip_option))]
    uuid: Option<&'a Uuid>,
    #[builder(default, setter(strip_option))]
    metadata: Option<&'a serde_json::Value>,
    #[builder(default, setter(strip_option))]
    task_type: Option<&'a str>,
    #[builder(default, setter(strip_option))]
    scheduled_at: Option<&'a DateTime<Utc>>,
    #[builder(default, setter(strip_option))]
    state: Option<FangTaskState>,
    #[builder(default, setter(strip_option))]
    error_message: Option<&'a str>,
    #[builder(default, setter(strip_option))]
    runnable: Option<&'a dyn AsyncRunnable>,
    #[builder(default, setter(strip_option))]
    backoff_seconds: Option<u32>,
    #[builder(default, setter(strip_option))]
    task: Option<&'a Task>,
    #[builder(default)]
    lease: Option<Duration>,
}

pub(crate) enum Res {
    Bigint(u64),
    Task(Task),
    MaybeTask(Option<Task>),
}

impl Res {
    pub(crate) fn unwrap_u64(self) -> u64 {
        match self {
            Res::Bigint(val) => val,
            _ => panic!("Can not unwrap a u64"),
        }
    }

    pub(crate) fn unwrap_task(self) -> Task {
        match self {
            Res::Task(task) => task,
            _ => panic!("Can not unwrap a task"),
        }
    }

    pub(crate) fn unwrap_maybe_task(self) -> Option<Task> {
        match self {
            Res::MaybeTask(task) => task,
            _ => panic!("Can not unwrap an optional task"),
        }
    }
}

impl BackendSqlX {
    pub(crate) async fn execute_query(
        &self,
        _query: SqlXQuery,
        _pool: &InternalPool,
        _params: QueryParams<'_>,
    ) -> Result<Res, AsyncQueueError> {
        match *self {
            #[cfg(feature = "asynk-postgres")]
            BackendSqlX::Pg => {
                let mut conn = _pool.unwrap_pg_pool().acquire().await?;
                BackendSqlXPg::execute_query(_query, &mut conn, _params).await
            }
            #[cfg(feature = "asynk-sqlite")]
            BackendSqlX::Sqlite => {
                let mut conn = _pool.unwrap_sqlite_pool().acquire().await?;
                BackendSqlXSQLite::execute_query(_query, &mut conn, _params).await
            }
            #[cfg(feature = "asynk-mysql")]
            BackendSqlX::MySql => {
                let mut conn = _pool.unwrap_mysql_pool().acquire().await?;
                BackendSqlXMySQL::execute_query(_query, &mut conn, _params).await
            }
        }
    }

    /// Runs the queries in order in one transaction, so a failing query undoes the ones before it
    pub(crate) async fn execute_queries_in_transaction(
        &self,
        _queries: Vec<(SqlXQuery, QueryParams<'_>)>,
        _pool: &InternalPool,
    ) -> Result<(), AsyncQueueError> {
        match *self {
            #[cfg(feature = "asynk-postgres")]
            BackendSqlX::Pg => {
                let mut transaction = _pool.unwrap_pg_pool().begin().await?;
                for (query, params) in _queries {
                    BackendSqlXPg::execute_query(query, &mut transaction, params).await?;
                }
                Ok(transaction.commit().await?)
            }
            #[cfg(feature = "asynk-sqlite")]
            BackendSqlX::Sqlite => {
                let mut transaction = _pool.unwrap_sqlite_pool().begin().await?;
                for (query, params) in _queries {
                    BackendSqlXSQLite::execute_query(query, &mut transaction, params).await?;
                }
                Ok(transaction.commit().await?)
            }
            #[cfg(feature = "asynk-mysql")]
            BackendSqlX::MySql => {
                let mut transaction = _pool.unwrap_mysql_pool().begin().await?;
                for (query, params) in _queries {
                    BackendSqlXMySQL::execute_query(query, &mut transaction, params).await?;
                }
                Ok(transaction.commit().await?)
            }
        }
    }

    // I think it is useful to have this method, although it is not used
    pub(crate) fn _name(&self) -> &str {
        match *self {
            #[cfg(feature = "asynk-postgres")]
            BackendSqlX::Pg => BackendSqlXPg::_name(),
            #[cfg(feature = "asynk-sqlite")]
            BackendSqlX::Sqlite => BackendSqlXSQLite::_name(),
            #[cfg(feature = "asynk-mysql")]
            BackendSqlX::MySql => BackendSqlXMySQL::_name(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum SqlXQuery {
    InsertTask,
    UpdateTaskState,
    FailTask,
    RemoveAllTask,
    RemoveAllScheduledTask,
    RemoveTask,
    RemoveTaskByMetadata,
    RemoveTaskType,
    FetchAndTouchTask,
    FindTaskById,
    RetryTask,
    InsertTaskIfNotExists,
    RefreshLease,
}

use crate::AsyncQueueError;
use crate::AsyncRunnable;
use crate::FangTaskState;
use crate::InternalPool;
use crate::Task;

pub(crate) fn calculate_hash(json: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(json.as_bytes());
    let result = hasher.finalize();
    hex::encode(result)
}

trait FangQueryable<DB>
where
    DB: Database,
    for<'r> Task: FromRow<'r, <DB as sqlx::Database>::Row>,
    for<'r> std::string::String: Encode<'r, DB> + Type<DB>,
    for<'r> &'r str: Encode<'r, DB> + Type<DB>,
    for<'r> i32: Encode<'r, DB> + Type<DB>,
    for<'r> DateTime<Utc>: Encode<'r, DB> + Type<DB>,
    for<'r> Option<DateTime<Utc>>: Encode<'r, DB> + Type<DB>,
    for<'r> &'r Uuid: Encode<'r, DB> + Type<DB>,
    for<'r> &'r serde_json::Value: Encode<'r, DB> + Type<DB>,
    for<'c> &'c mut DB::Connection: Executor<'c, Database = DB>,
    for<'r> <DB as Database>::Arguments<'r>: IntoArguments<'r, DB>,
    <DB as Database>::QueryResult: Into<AnyQueryResult>,
{
    /// Claims the oldest due task of a type in one statement, so no other worker can claim it in between.
    /// With a lease, an `in_progress` task last refreshed before `now - lease` is claimed again as a retry.
    async fn fetch_and_touch_task(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Option<Task>, AsyncQueueError> {
        // Unwraps by QueryParams are safe because the responsibility is of the caller
        // and the caller is the library itself
        let task_type = params.task_type.unwrap();

        let now = Utc::now();

        let task: Option<Task> = sqlx::query_as(query)
            .bind(task_type)
            .bind(now)
            .bind(params.lease.map(|lease| now - lease))
            .fetch_optional(&mut *conn)
            .await?;

        Ok(task)
    }

    async fn refresh_lease(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let now = Utc::now();

        Ok(sqlx::query(query)
            .bind(now)
            .bind(params.uuid.unwrap())
            .execute(&mut *conn)
            .await?
            .into()
            .rows_affected())
    }

    async fn find_task_by_uniq_hash(
        query: &str,
        conn: &mut DB::Connection,
        params: &QueryParams<'_>,
    ) -> Option<Task> {
        let metadata = params.metadata.unwrap();

        let uniq_hash = calculate_hash(&metadata.to_string());

        sqlx::query_as(query)
            .bind(uniq_hash)
            .fetch_one(&mut *conn)
            .await
            .ok()
    }

    async fn find_task_by_id(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let uuid = params.uuid.unwrap();

        let task: Task = sqlx::query_as(query)
            .bind(uuid)
            .fetch_one(&mut *conn)
            .await?;

        Ok(task)
    }

    async fn retry_task(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let now = Utc::now();

        let scheduled_at = now + Duration::seconds(params.backoff_seconds.unwrap() as i64);

        let task = params.task.unwrap();
        let retries = task.retries + 1;

        let uuid = task.id;

        let error = params.error_message.unwrap();

        let failed_task: Task = sqlx::query_as(query)
            .bind(error)
            .bind(retries)
            .bind(scheduled_at)
            .bind(now)
            .bind(&uuid)
            .fetch_one(&mut *conn)
            .await?;

        Ok(failed_task)
    }

    async fn insert_task_uniq(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let uuid = Uuid::new_v4();

        let metadata = params.metadata.unwrap();

        let metadata_str = metadata.to_string();
        let scheduled_at = params.scheduled_at.unwrap();

        let task_type = params.task_type.unwrap();

        let uniq_hash = calculate_hash(&metadata_str);

        let task: Task = sqlx::query_as(query)
            .bind(&uuid)
            .bind(metadata)
            .bind(task_type)
            .bind(uniq_hash)
            .bind(scheduled_at)
            .fetch_one(&mut *conn)
            .await?;
        Ok(task)
    }

    async fn insert_task(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let uuid = Uuid::new_v4();

        let scheduled_at = params.scheduled_at.unwrap();

        let metadata = params.metadata.unwrap();
        let task_type = params.task_type.unwrap();

        let task: Task = sqlx::query_as(query)
            .bind(&uuid)
            .bind(metadata)
            .bind(task_type)
            .bind(scheduled_at)
            .fetch_one(&mut *conn)
            .await?;

        Ok(task)
    }

    async fn update_task_state(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let updated_at = Utc::now();

        let state_str: &str = params.state.unwrap().into();

        let uuid = params.uuid.unwrap();

        let task: Task = sqlx::query_as(query)
            .bind(state_str)
            .bind(updated_at)
            .bind(uuid)
            .fetch_one(&mut *conn)
            .await?;

        Ok(task)
    }

    async fn fail_task(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let updated_at = Utc::now();

        let uuid = params.task.unwrap().id;

        let error_message = params.error_message.unwrap();

        let failed_task: Task = sqlx::query_as(query)
            .bind(<&str>::from(FangTaskState::Failed))
            .bind(error_message)
            .bind(updated_at)
            .bind(&uuid)
            .fetch_one(&mut *conn)
            .await?;

        Ok(failed_task)
    }

    async fn remove_all_task(
        query: &str,
        conn: &mut DB::Connection,
    ) -> Result<u64, AsyncQueueError> {
        // This converts <DB>QueryResult to AnyQueryResult and then to u64
        // do not delete into() method and do not delete Into<AnyQueryResult> trait bound
        Ok(sqlx::query(query)
            .execute(&mut *conn)
            .await?
            .into()
            .rows_affected())
    }

    async fn remove_all_scheduled_tasks(
        query: &str,
        conn: &mut DB::Connection,
    ) -> Result<u64, AsyncQueueError> {
        let now = Utc::now();

        // This converts <DB>QueryResult to AnyQueryResult and then to u64
        // do not delete into() method and do not delete Into<AnyQueryResult> trait bound

        Ok(sqlx::query(query)
            .bind(now)
            .execute(&mut *conn)
            .await?
            .into()
            .rows_affected())
    }

    async fn remove_task(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let uuid = params.uuid.unwrap();

        let result = sqlx::query(query)
            .bind(uuid)
            .execute(&mut *conn)
            .await?
            .into()
            .rows_affected();

        if result != 1 {
            Err(AsyncQueueError::ResultError {
                expected: 1,
                found: result,
            })
        } else {
            Ok(result)
        }
    }

    async fn remove_task_by_metadata(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let metadata = serde_json::to_value(params.runnable.unwrap())?;

        let uniq_hash = calculate_hash(&metadata.to_string());

        Ok(sqlx::query(query)
            .bind(uniq_hash)
            .execute(&mut *conn)
            .await?
            .into()
            .rows_affected())
    }

    async fn remove_task_type(
        query: &str,
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let task_type = params.task_type.unwrap();

        Ok(sqlx::query(query)
            .bind(task_type)
            .execute(&mut *conn)
            .await?
            .into()
            .rows_affected())
    }

    async fn insert_task_if_not_exists(
        queries: (&str, &str),
        conn: &mut DB::Connection,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        match Self::find_task_by_uniq_hash(queries.0, &mut *conn, &params).await {
            Some(task) => Ok(task),
            None => Self::insert_task_uniq(queries.1, conn, params).await,
        }
    }
}
