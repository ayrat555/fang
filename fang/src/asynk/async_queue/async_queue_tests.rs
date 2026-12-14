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

/// This macro creates a module with tests for a `Queueable` type.
///
/// Arguments:
/// + `$mod`: Name for the module
/// + `$q`: Full path to type that implements `AsyncQueueable`
/// + `$e`: An expression that returns a value of `$q` suitable for testing.
///   + Multiple values returned by `$e` must be able to be interacted with concurrently without interfering with each other.
///   + `$q` must have a `with_max_pool_size` method that opens more connections to the same storage.
///   + `$q` must have a `refuse_inserts` method that makes its storage refuse every new task.
macro_rules! test_asynk_queue {
    ($mod:ident, $q:ty, $e:expr) => {
        mod $mod {
            use chrono::Duration;
            use chrono::SubsecRound;
            use chrono::Utc;
            use $crate::async_queue::async_queue_tests::{
                AsyncTask, AsyncTaskSchedule, AsyncUniqTask,
            };
            use $crate::asynk::async_queue::AsyncQueueable;
            use $crate::FangTaskState;
            use $crate::Finish;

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

                let task = test.fetch_and_touch_task(None, None).await.unwrap().unwrap();

                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(1), number);
                assert_eq!(Some("AsyncTask"), type_task);

                let task = test.fetch_and_touch_task(None, None).await.unwrap().unwrap();
                let metadata = task.metadata.as_object().unwrap();
                let number = metadata["number"].as_u64();
                let type_task = metadata["type"].as_str();

                assert_eq!(Some(2), number);
                assert_eq!(Some("AsyncTask"), type_task);
            }

            #[tokio::test]
            async fn fetch_and_touch_claims_each_task_once() {
                let test: $q = $e.await;
                let workers = test.with_max_pool_size(8).await;

                for number in 0..20 {
                    test.insert_task(&AsyncTask { number }).await.unwrap();
                }

                let mut claims = tokio::task::JoinSet::new();
                for _ in 0..8 {
                    let worker = workers.clone();
                    claims.spawn(async move {
                        let mut claimed = Vec::new();
                        while let Some(task) = worker.fetch_and_touch_task(None, None).await.unwrap() {
                            claimed.push(task.id);
                        }
                        claimed
                    });
                }

                let mut ids = Vec::new();
                while let Some(claimed) = claims.join_next().await {
                    ids.extend(claimed.unwrap());
                }
                let distinct: std::collections::HashSet<_> = ids.iter().collect();

                assert_eq!(20, distinct.len());
                assert_eq!(20, ids.len());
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
            async fn an_expired_lease_is_claimed_again_as_a_retry() {
                let test: $q = $e.await;
                let lease = Some(std::time::Duration::from_secs(1));

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();
                test.fetch_and_touch_task(None, lease).await.unwrap().unwrap();
                assert_eq!(None, test.fetch_and_touch_task(None, lease).await.unwrap());

                tokio::time::sleep(std::time::Duration::from_secs(2)).await;

                assert_eq!(None, test.fetch_and_touch_task(None, None).await.unwrap());
                let recovered = test.fetch_and_touch_task(None, lease).await.unwrap().unwrap();
                assert_eq!(task.id, recovered.id);
                assert_eq!(FangTaskState::InProgress, recovered.state);
                assert_eq!(1, recovered.retries);
            }

            #[tokio::test]
            async fn a_refreshed_lease_is_not_claimed_again() {
                let test: $q = $e.await;
                let lease = Some(std::time::Duration::from_secs(1));

                test.insert_task(&AsyncTask { number: 1 }).await.unwrap();
                let claimed = test.fetch_and_touch_task(None, lease).await.unwrap().unwrap();

                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                test.refresh_lease(&claimed).await.unwrap();

                assert_eq!(None, test.fetch_and_touch_task(None, lease).await.unwrap());
            }

            #[tokio::test]
            async fn finish_task_finishes_the_run_as_told() {
                let test: $q = $e.await;

                let finishes = [
                    (Finish::Finished, Some(FangTaskState::Finished)),
                    (
                        Finish::Failed {
                            error_message: "failed",
                        },
                        Some(FangTaskState::Failed),
                    ),
                    (
                        Finish::Retried {
                            backoff_seconds: 60,
                            error_message: "failed",
                        },
                        Some(FangTaskState::Retried),
                    ),
                    (Finish::Removed, None),
                ];

                for (finish, state) in finishes {
                    let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();
                    let claimed = test.fetch_and_touch_task(None, None).await.unwrap().unwrap();
                    assert_eq!(task.id, claimed.id);

                    test.finish_task(&claimed, finish, None).await.unwrap();

                    let finished = test.find_task_by_id(&task.id).await.ok();
                    assert_eq!(state, finished.map(|task| task.state));
                }
            }

            #[tokio::test]
            async fn finish_task_schedules_the_next_run() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();
                let claimed = test.fetch_and_touch_task(None, None).await.unwrap().unwrap();
                let next = AsyncTaskSchedule {
                    number: 2,
                    datetime: (Utc::now() + Duration::seconds(60))
                        .round_subsecs(0)
                        .to_string(),
                };

                test.finish_task(&claimed, Finish::Finished, Some(&next))
                    .await
                    .unwrap();

                let finished = test.find_task_by_id(&task.id).await.unwrap();
                assert_eq!(FangTaskState::Finished, finished.state);
                assert_eq!(1, test.remove_all_scheduled_tasks().await.unwrap());
            }

            #[tokio::test]
            async fn a_run_whose_next_run_is_refused_stays_in_progress() {
                let test: $q = $e.await;

                let task = test.insert_task(&AsyncTask { number: 1 }).await.unwrap();
                let claimed = test.fetch_and_touch_task(None, None).await.unwrap().unwrap();
                let next = AsyncTaskSchedule {
                    number: 2,
                    datetime: (Utc::now() + Duration::seconds(60))
                        .round_subsecs(0)
                        .to_string(),
                };
                test.refuse_inserts().await;

                assert!(test
                    .finish_task(&claimed, Finish::Finished, Some(&next))
                    .await
                    .is_err());

                let unfinished = test.find_task_by_id(&task.id).await.unwrap();
                assert_eq!(FangTaskState::InProgress, unfinished.state);
            }
        }
    };
}

pub(crate) use test_asynk_queue;
