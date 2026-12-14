use super::AsyncQueueable;
use crate::asynk::AsyncRunnable;
use crate::FangError;
use crate::Scheduled;
use async_trait::async_trait;
use chrono::DateTime;
use chrono::Utc;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(crate) struct AsyncTask {
    pub number: u16,
}

#[typetag::serde]
#[async_trait]
impl AsyncRunnable for AsyncTask {
    async fn run(&self, _queueable: &dyn AsyncQueueable) -> Result<(), FangError> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct AsyncUniqTask {
    pub number: u16,
}

#[typetag::serde]
#[async_trait]
impl AsyncRunnable for AsyncUniqTask {
    async fn run(&self, _queueable: &dyn AsyncQueueable) -> Result<(), FangError> {
        Ok(())
    }

    fn uniq(&self) -> bool {
        true
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct AsyncTaskSchedule {
    pub number: u16,
    pub datetime: String,
}

#[typetag::serde]
#[async_trait]
impl AsyncRunnable for AsyncTaskSchedule {
    async fn run(&self, _queueable: &dyn AsyncQueueable) -> Result<(), FangError> {
        Ok(())
    }

    fn cron(&self) -> Option<Scheduled> {
        let datetime = self.datetime.parse::<DateTime<Utc>>().ok()?;
        Some(Scheduled::ScheduleOnce(datetime))
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct AsyncCronTask {
    pub number: u16,
    /// Stands in for a cron pattern, which lives in the code rather than in the task's metadata
    #[serde(skip)]
    pub next_run: DateTime<Utc>,
}

#[typetag::serde]
#[async_trait]
impl AsyncRunnable for AsyncCronTask {
    async fn run(&self, _queueable: &dyn AsyncQueueable) -> Result<(), FangError> {
        Ok(())
    }

    fn uniq(&self) -> bool {
        true
    }

    fn cron(&self) -> Option<Scheduled> {
        Some(Scheduled::ScheduleOnce(self.next_run))
    }
}

/// This macro creates a module with tests for a `Queueable` type.
///
/// Arguments:
/// + `$mod`: Name for the module
/// + `$q`: Full path to type that implements `AsyncQueueable`
/// + `$e`: An expression that returns a value of `$q` suitable for testing.
///   + Multiple values returned by `$e` must be able to be interacted with concurrently without interfering with each other.
///   + `$q` must have a `sync_cron_tasks` method, and a `refuse_inserts` method that makes its storage refuse every new task.
macro_rules! test_asynk_queue {
    ($mod:ident, $q:ty, $e:expr) => {
        mod $mod {
            use chrono::Duration;
            use chrono::SubsecRound;
            use chrono::Utc;
            use $crate::async_queue::async_queue_tests::{
                AsyncCronTask, AsyncTask, AsyncTaskSchedule, AsyncUniqTask,
            };
            use $crate::asynk::async_queue::AsyncQueueError;
            use $crate::asynk::async_queue::AsyncQueueable;
            use $crate::FangTaskState;

            #[tokio::test]
            async fn insert_task_creates_new_task() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);
            }

            #[tokio::test]
            async fn update_task_state_test() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();
                let id = task.id;

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let finished_task = test
                    .update_task_state(&task, FangTaskState::Finished)
                    .await
                    .unwrap();

                assert_eq!(id, finished_task.id);
                assert_eq!(FangTaskState::Finished, finished_task.state);
            }

            #[tokio::test]
            async fn failed_task_test() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();
                let id = task.id;

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let failed_task = test.fail_task(&task, "Some error").await.unwrap();

                assert_eq!(id, failed_task.id);
                assert_eq!(Some("Some error"), failed_task.error_message.as_deref());
                assert_eq!(FangTaskState::Failed, failed_task.state);
            }

            #[tokio::test]
            async fn remove_all_tasks_test() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let task = test.insert_task(&AsyncTask { number: 2 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(2), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let result = test.remove_all_tasks().await.unwrap();
                assert_eq!(2, result);
            }

            #[tokio::test]
            async fn schedule_task_test() {
                let test: $q = $e.await;

                let datetime = (Utc::now() + Duration::seconds(7)).round_subsecs(0);

                let task = &AsyncTaskSchedule {
                    number: 1,
                    datetime: datetime.to_string(),
                };

                let task = test.schedule_task(task).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTaskSchedule"), type_task);
                assert_eq!(task.scheduled_at, datetime);
            }

            #[tokio::test]
            async fn remove_all_scheduled_tasks_test() {
                let test: $q = $e.await;

                let datetime = (Utc::now() + Duration::seconds(7)).round_subsecs(0);

                let task1 = &AsyncTaskSchedule {
                    number: 1,
                    datetime: datetime.to_string(),
                };

                let task2 = &AsyncTaskSchedule {
                    number: 2,
                    datetime: datetime.to_string(),
                };

                test.schedule_task(task1).await.unwrap();
                test.schedule_task(task2).await.unwrap();

                let number = test.remove_all_scheduled_tasks().await.unwrap();

                assert_eq!(2, number);
            }

            #[tokio::test]
            async fn fetch_and_touch_test() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let task = test.insert_task(&AsyncTask { number: 2 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(2), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let task = test.fetch_and_touch_task(None).await.unwrap().unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let task = test.fetch_and_touch_task(None).await.unwrap().unwrap();
                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(2), number);
                assert_eq!(Some("AsyncTask"), type_task);
            }

            #[tokio::test]
            async fn remove_tasks_type_test() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let task = test.insert_task(&AsyncTask { number: 2 }).await.unwrap();

                let metadata = task.metadata.as_object().unwrap();

                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(2), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let result = test.remove_tasks_type("mytype").await.unwrap();

                assert_eq!(0, result);

                let result = test.remove_tasks_type("common").await.unwrap();
                assert_eq!(2, result);
            }

            #[tokio::test]
            async fn remove_tasks_by_metadata() {
                //console_subscriber::init();
                let test: $q = $e.await;

                let task = test
                    .insert_task(&AsyncUniqTask { number: 1 })
                    .await
                    .unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncUniqTask"), type_task);

                let task = test
                    .insert_task(&AsyncUniqTask { number: 2 })
                    .await
                    .unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(2), number);
                assert_eq!(Some("AsyncUniqTask"), type_task);

                let result = test
                    .remove_task_by_metadata(&AsyncUniqTask { number: 0 })
                    .await
                    .unwrap();
                assert_eq!(0, result);

                let result = test
                    .remove_task_by_metadata(&AsyncUniqTask { number: 1 })
                    .await
                    .unwrap();
                assert_eq!(1, result);
            }

            #[tokio::test]
            async fn sync_cron_tasks_moves_a_declared_run_to_its_next_time() {
                let test: $q = $e.await;
                let in_an_hour = (Utc::now() + Duration::hours(1)).round_subsecs(0);
                let in_two_hours = in_an_hour + Duration::hours(1);

                let queued = test
                    .schedule_task(&AsyncCronTask {
                        number: 1,
                        next_run: in_an_hour,
                    })
                    .await
                    .unwrap();

                let declared = AsyncCronTask {
                    number: 1,
                    next_run: in_two_hours,
                };
                assert_eq!(0, test.sync_cron_tasks(&[&declared]).await.unwrap());

                let synced = test.find_task_by_id(&queued.id).await.unwrap();
                assert_eq!(FangTaskState::New, synced.state);
                assert_eq!(in_two_hours, synced.scheduled_at);
                assert_eq!(1, test.remove_all_scheduled_tasks().await.unwrap());
            }

            #[tokio::test]
            async fn sync_cron_tasks_keeps_the_backoff_of_a_retried_run() {
                let test: $q = $e.await;
                let in_an_hour = (Utc::now() + Duration::hours(1)).round_subsecs(0);

                let queued = test
                    .schedule_task(&AsyncCronTask {
                        number: 1,
                        next_run: in_an_hour,
                    })
                    .await
                    .unwrap();
                let retried = test.schedule_retry(&queued, 60, "failed").await.unwrap();

                let declared = AsyncCronTask {
                    number: 1,
                    next_run: in_an_hour,
                };
                assert_eq!(0, test.sync_cron_tasks(&[&declared]).await.unwrap());

                let synced = test.find_task_by_id(&queued.id).await.unwrap();
                assert_eq!(FangTaskState::Retried, synced.state);
                assert_eq!(retried.scheduled_at, synced.scheduled_at);
            }

            #[tokio::test]
            async fn sync_cron_tasks_replaces_other_runs_of_a_declared_type() {
                let test: $q = $e.await;
                let in_an_hour = (Utc::now() + Duration::hours(1)).round_subsecs(0);

                let stale = test
                    .schedule_task(&AsyncCronTask {
                        number: 1,
                        next_run: in_an_hour,
                    })
                    .await
                    .unwrap();
                let other_type = test
                    .insert_task(&AsyncUniqTask { number: 1 })
                    .await
                    .unwrap();

                let declared = AsyncCronTask {
                    number: 2,
                    next_run: in_an_hour,
                };
                assert_eq!(1, test.sync_cron_tasks(&[&declared]).await.unwrap());

                assert!(test.find_task_by_id(&stale.id).await.is_err());
                assert!(test.find_task_by_id(&other_type.id).await.is_ok());
                let scheduled = test.schedule_task(&declared).await.unwrap();
                assert_eq!(in_an_hour, scheduled.scheduled_at);
                assert_eq!(1, test.remove_all_scheduled_tasks().await.unwrap());
            }

            #[tokio::test]
            async fn sync_cron_tasks_leaves_in_progress_runs_alone() {
                let test: $q = $e.await;
                let in_an_hour = (Utc::now() + Duration::hours(1)).round_subsecs(0);

                let running = test
                    .insert_task(&AsyncCronTask {
                        number: 1,
                        next_run: in_an_hour,
                    })
                    .await
                    .unwrap();
                test.fetch_and_touch_task(None).await.unwrap().unwrap();

                let declared = AsyncCronTask {
                    number: 2,
                    next_run: in_an_hour,
                };
                assert_eq!(0, test.sync_cron_tasks(&[&declared]).await.unwrap());

                let still_running = test.find_task_by_id(&running.id).await.unwrap();
                assert_eq!(FangTaskState::InProgress, still_running.state);
                assert_eq!(1, test.remove_all_scheduled_tasks().await.unwrap());
            }

            #[tokio::test]
            async fn sync_cron_tasks_refuses_a_task_that_isnt_uniq() {
                let test: $q = $e.await;

                let declared = AsyncTaskSchedule {
                    number: 1,
                    datetime: Utc::now().round_subsecs(0).to_string(),
                };

                assert!(matches!(
                    test.sync_cron_tasks(&[&declared]).await,
                    Err(AsyncQueueError::TaskNotUniqError)
                ));
            }

            #[tokio::test]
            async fn a_refused_insert_undoes_the_whole_sync() {
                let test: $q = $e.await;
                let in_an_hour = (Utc::now() + Duration::hours(1)).round_subsecs(0);

                let stale = test
                    .schedule_task(&AsyncCronTask {
                        number: 1,
                        next_run: in_an_hour,
                    })
                    .await
                    .unwrap();
                test.refuse_inserts().await;

                let declared = AsyncCronTask {
                    number: 2,
                    next_run: in_an_hour,
                };
                assert!(test.sync_cron_tasks(&[&declared]).await.is_err());

                assert!(test.find_task_by_id(&stale.id).await.is_ok());
            }
        }
    };
}

pub(crate) use test_asynk_queue;
