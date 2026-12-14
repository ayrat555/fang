use chrono::{DateTime, Utc};
use sha2::Digest;
use sha2::Sha256;
use {
    chrono::Duration, sqlx::any::AnyQueryResult, sqlx::Database, sqlx::Encode, sqlx::Executor,
    sqlx::FromRow, sqlx::IntoArguments, sqlx::Pool, sqlx::Type,
};

use std::collections::{BTreeSet, HashMap, HashSet};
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
    #[builder(default, setter(strip_option))]
    cron_tasks: Option<&'a [CronTask]>,
}

/// A cron task the code declares, with its next run time
pub(crate) struct CronTask {
    pub(crate) metadata: serde_json::Value,
    pub(crate) task_type: String,
    pub(crate) scheduled_at: DateTime<Utc>,
}

pub(crate) enum Res {
    Bigint(u64),
    Task(Task),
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
                BackendSqlXPg::execute_query(_query, _pool.unwrap_pg_pool(), _params).await
            }
            #[cfg(feature = "asynk-sqlite")]
            BackendSqlX::Sqlite => {
                BackendSqlXSQLite::execute_query(_query, _pool.unwrap_sqlite_pool(), _params).await
            }
            #[cfg(feature = "asynk-mysql")]
            BackendSqlX::MySql => {
                BackendSqlXMySQL::execute_query(_query, _pool.unwrap_mysql_pool(), _params).await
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
    FetchTaskType,
    FindTaskById,
    RetryTask,
    InsertTaskIfNotExists,
    SyncCronTasks,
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
    for<'r> &'r Uuid: Encode<'r, DB> + Type<DB>,
    for<'r> &'r serde_json::Value: Encode<'r, DB> + Type<DB>,
    for<'r> &'r Pool<DB>: Executor<'r, Database = DB>,
    for<'c> &'c mut DB::Connection: Executor<'c, Database = DB>,
    for<'r> <DB as Database>::Arguments<'r>: IntoArguments<'r, DB>,
    <DB as Database>::QueryResult: Into<AnyQueryResult>,
{
    async fn fetch_task_type(
        query: &str,
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        // Unwraps by QueryParams are safe because the responsibility is of the caller
        // and the caller is the library itself
        let task_type = params.task_type.unwrap();

        let now = Utc::now();

        let task: Task = sqlx::query_as(query)
            .bind(task_type)
            .bind(now)
            .fetch_one(pool)
            .await?;

        Ok(task)
    }

    async fn find_task_by_uniq_hash(
        query: &str,
        pool: &Pool<DB>,
        params: &QueryParams<'_>,
    ) -> Option<Task> {
        let metadata = params.metadata.unwrap();

        let uniq_hash = calculate_hash(&metadata.to_string());

        sqlx::query_as(query)
            .bind(uniq_hash)
            .fetch_one(pool)
            .await
            .ok()
    }

    async fn find_task_by_id(
        query: &str,
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let uuid = params.uuid.unwrap();

        let task: Task = sqlx::query_as(query).bind(uuid).fetch_one(pool).await?;

        Ok(task)
    }

    async fn retry_task(
        query: &str,
        pool: &Pool<DB>,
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
            .fetch_one(pool)
            .await?;

        Ok(failed_task)
    }

    async fn insert_task_uniq(
        query: &str,
        pool: &Pool<DB>,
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
            .fetch_one(pool)
            .await?;
        Ok(task)
    }

    async fn insert_task(
        query: &str,
        pool: &Pool<DB>,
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
            .fetch_one(pool)
            .await?;

        Ok(task)
    }

    async fn update_task_state(
        query: &str,
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        let updated_at = Utc::now();

        let state_str: &str = params.state.unwrap().into();

        let uuid = params.uuid.unwrap();

        let task: Task = sqlx::query_as(query)
            .bind(state_str)
            .bind(updated_at)
            .bind(uuid)
            .fetch_one(pool)
            .await?;

        Ok(task)
    }

    async fn fail_task(
        query: &str,
        pool: &Pool<DB>,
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
            .fetch_one(pool)
            .await?;

        Ok(failed_task)
    }

    async fn remove_all_task(query: &str, pool: &Pool<DB>) -> Result<u64, AsyncQueueError> {
        // This converts <DB>QueryResult to AnyQueryResult and then to u64
        // do not delete into() method and do not delete Into<AnyQueryResult> trait bound
        Ok(sqlx::query(query)
            .execute(pool)
            .await?
            .into()
            .rows_affected())
    }

    async fn remove_all_scheduled_tasks(
        query: &str,
        pool: &Pool<DB>,
    ) -> Result<u64, AsyncQueueError> {
        let now = Utc::now();

        // This converts <DB>QueryResult to AnyQueryResult and then to u64
        // do not delete into() method and do not delete Into<AnyQueryResult> trait bound

        Ok(sqlx::query(query)
            .bind(now)
            .execute(pool)
            .await?
            .into()
            .rows_affected())
    }

    async fn remove_task(
        query: &str,
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let uuid = params.uuid.unwrap();

        let result = sqlx::query(query)
            .bind(uuid)
            .execute(pool)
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
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let metadata = serde_json::to_value(params.runnable.unwrap())?;

        let uniq_hash = calculate_hash(&metadata.to_string());

        Ok(sqlx::query(query)
            .bind(uniq_hash)
            .execute(pool)
            .await?
            .into()
            .rows_affected())
    }

    async fn remove_task_type(
        query: &str,
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let task_type = params.task_type.unwrap();

        Ok(sqlx::query(query)
            .bind(task_type)
            .execute(pool)
            .await?
            .into()
            .rows_affected())
    }

    async fn insert_task_if_not_exists(
        queries: (&str, &str),
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<Task, AsyncQueueError> {
        match Self::find_task_by_uniq_hash(queries.0, pool, &params).await {
            Some(task) => Ok(task),
            None => Self::insert_task_uniq(queries.1, pool, params).await,
        }
    }

    /// Makes the waiting runs of the declared cron tasks' Rust types and task types match them, in one
    /// transaction, and returns how many it removed. A waiting run of a declared task is kept, and a `new` one
    /// that isn't due yet moves to the task's next run time. Every other waiting run is removed, and a declared
    /// task with no waiting run is inserted.
    async fn sync_cron_tasks(
        queries: (&str, &str, &str, &str),
        pool: &Pool<DB>,
        params: QueryParams<'_>,
    ) -> Result<u64, AsyncQueueError> {
        let (find_query, reschedule_query, remove_query, insert_query) = queries;

        let cron_tasks = params.cron_tasks.unwrap();

        let now = Utc::now();

        let next_runs: HashMap<String, DateTime<Utc>> = cron_tasks
            .iter()
            .map(|task| {
                (
                    calculate_hash(&task.metadata.to_string()),
                    task.scheduled_at,
                )
            })
            .collect();

        // typetag stores each task's Rust type name under "type"
        let types: BTreeSet<(&str, &str)> = cron_tasks
            .iter()
            .map(|task| {
                (
                    task.task_type.as_str(),
                    task.metadata["type"].as_str().unwrap_or_default(),
                )
            })
            .collect();

        let mut transaction = pool.begin().await?;

        let mut kept = HashSet::new();
        let mut removed = 0;

        for (task_type, type_name) in types {
            let waiting: Vec<Task> = sqlx::query_as(find_query)
                .bind(task_type)
                .bind(type_name)
                .fetch_all(&mut *transaction)
                .await?;

            for task in waiting {
                match task.uniq_hash.filter(|hash| !kept.contains(hash)) {
                    Some(hash) if next_runs.contains_key(&hash) => {
                        if task.state == FangTaskState::New && task.scheduled_at > now {
                            sqlx::query(reschedule_query)
                                .bind(next_runs[&hash])
                                .bind(now)
                                .bind(&task.id)
                                .execute(&mut *transaction)
                                .await?;
                        }

                        kept.insert(hash);
                    }
                    _ => {
                        sqlx::query(remove_query)
                            .bind(&task.id)
                            .execute(&mut *transaction)
                            .await?;

                        removed += 1;
                    }
                }
            }
        }

        for task in cron_tasks {
            let uniq_hash = calculate_hash(&task.metadata.to_string());

            if kept.insert(uniq_hash.clone()) {
                sqlx::query(insert_query)
                    .bind(&Uuid::new_v4())
                    .bind(&task.metadata)
                    .bind(task.task_type.as_str())
                    .bind(uniq_hash)
                    .bind(task.scheduled_at)
                    .execute(&mut *transaction)
                    .await?;
            }
        }

        transaction.commit().await?;

        Ok(removed)
    }
}
