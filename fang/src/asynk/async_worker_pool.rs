use crate::asynk::async_queue::AsyncQueueable;
use crate::asynk::async_queue::DEFAULT_TASK_TYPE;
use crate::asynk::async_worker::AsyncWorker;
use crate::FangError;
use crate::{RetentionMode, SleepParams};
use async_recursion::async_recursion;
use log::error;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use typed_builder::TypedBuilder;

#[derive(TypedBuilder, Clone)]
pub struct AsyncWorkerPool<AQueue>
where
    AQueue: AsyncQueueable + Clone + Sync + 'static,
{
    #[builder(setter(into))]
    /// the AsyncWorkerPool uses a queue to control the tasks that will be executed.
    pub queue: AQueue,
    /// sleep_params controls how much time a worker will sleep while waiting for tasks
    #[builder(default, setter(into))]
    pub sleep_params: SleepParams,
    /// retention_mode controls if  tasks should be persisted after execution
    #[builder(default, setter(into))]
    pub retention_mode: RetentionMode,
    /// the number of workers of the AsyncWorkerPool.
    #[builder(setter(into))]
    pub number_of_workers: u32,
    /// The type of tasks that will be executed by `AsyncWorkerPool`.
    #[builder(default=DEFAULT_TASK_TYPE.to_string(), setter(into))]
    pub task_type: String,
}

/// Shuts down the workers of a started `AsyncWorkerPool`. Dropping it leaves them running.
pub struct AsyncWorkerPoolHandle {
    shutdown: Arc<watch::Sender<bool>>,
    workers: Vec<JoinHandle<()>>,
}

impl AsyncWorkerPoolHandle {
    /// Stops the workers from claiming more tasks, and waits up to `grace` for their running tasks
    /// to finish. Returns whether every worker stopped in time. A worker still running a task then
    /// stops once the task finishes, so a process that exits first leaves the task `in_progress`.
    pub async fn shutdown(self, grace: Duration) -> bool {
        self.shutdown.send_replace(true);

        tokio::time::timeout(grace, async {
            for worker in self.workers {
                // An error means the supervisor panicked, which stopped it too
                let _ = worker.await;
            }
        })
        .await
        .is_ok()
    }
}

impl<AQueue> AsyncWorkerPool<AQueue>
where
    AQueue: AsyncQueueable + Clone + Sync + 'static,
{
    /// Starts the configured number of workers
    /// This is necessary in order to execute tasks.
    /// The returned handle shuts them down.
    pub async fn start(&mut self) -> AsyncWorkerPoolHandle {
        let shutdown = Arc::new(watch::channel(false).0);
        let workers = (0..self.number_of_workers)
            .map(|idx| tokio::spawn(Self::supervise_task(self.clone(), shutdown.clone(), 0, idx)))
            .collect();

        AsyncWorkerPoolHandle { shutdown, workers }
    }

    #[async_recursion]
    async fn supervise_task(
        pool: AsyncWorkerPool<AQueue>,
        shutdown: Arc<watch::Sender<bool>>,
        restarts: u64,
        worker_number: u32,
    ) {
        let restarts = restarts + 1;
        let join_handle = Self::spawn_worker(
            pool.queue.clone(),
            pool.sleep_params.clone(),
            pool.retention_mode.clone(),
            pool.task_type.clone(),
            shutdown.clone(),
        )
        .await;

        if (join_handle.await).is_err() {
            error!(
                "Worker {} stopped. Restarting. the number of restarts {}",
                worker_number, restarts,
            );
            Self::supervise_task(pool, shutdown, restarts, worker_number).await;
        }
    }

    async fn spawn_worker(
        queue: AQueue,
        sleep_params: SleepParams,
        retention_mode: RetentionMode,
        task_type: String,
        shutdown: Arc<watch::Sender<bool>>,
    ) -> JoinHandle<Result<(), FangError>> {
        tokio::spawn(async move {
            Self::run_worker(queue, sleep_params, retention_mode, task_type, shutdown).await
        })
    }
    async fn run_worker(
        queue: AQueue,
        sleep_params: SleepParams,
        retention_mode: RetentionMode,
        task_type: String,
        shutdown: Arc<watch::Sender<bool>>,
    ) -> Result<(), FangError> {
        let mut worker: AsyncWorker<AQueue> = AsyncWorker {
            queue,
            sleep_params,
            retention_mode,
            task_type,
            shutdown,
        };

        worker.run_tasks().await
    }
}

#[cfg(all(test, feature = "asynk-postgres"))]
mod async_worker_pool_tests {
    use super::AsyncWorkerPool;
    use crate::asynk::async_queue::AsyncQueue;
    use crate::asynk::async_queue::AsyncQueueable;
    use crate::asynk::AsyncRunnable;
    use crate::FangError;
    use crate::FangTaskState;
    use crate::RetentionMode;
    use crate::Scheduled;
    use crate::SleepParams;
    use crate::Task;
    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};
    use std::time::Duration;

    /// Runs for `millis`, and recurs once a year if `cron`
    #[derive(Serialize, Deserialize)]
    struct PoolTask {
        millis: u64,
        cron: bool,
    }

    #[typetag::serde]
    #[async_trait]
    impl AsyncRunnable for PoolTask {
        async fn run(&self, _queueable: &dyn AsyncQueueable) -> Result<(), FangError> {
            tokio::time::sleep(Duration::from_millis(self.millis)).await;
            Ok(())
        }

        fn task_type(&self) -> String {
            "pool_task".to_string()
        }

        fn cron(&self) -> Option<Scheduled> {
            self.cron
                .then(|| Scheduled::CronPattern("0 0 0 1 1 * *".to_string()))
        }
    }

    fn pool(queue: &AsyncQueue, sleep_period: Duration) -> AsyncWorkerPool<AsyncQueue> {
        AsyncWorkerPool::builder()
            .queue(queue.clone())
            .number_of_workers(1_u32)
            .task_type("pool_task")
            .retention_mode(RetentionMode::KeepAll)
            .sleep_params(SleepParams {
                sleep_period,
                max_sleep_period: sleep_period,
                min_sleep_period: sleep_period,
                sleep_step: Duration::ZERO,
            })
            .build()
    }

    async fn wait_for_state(queue: &AsyncQueue, task: &Task, state: FangTaskState) {
        for _ in 0..100 {
            if queue.find_task_by_id(&task.id).await.unwrap().state == state {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("task {} never reached {state:?}", task.id);
    }

    #[tokio::test]
    async fn shutdown_lets_the_running_task_finish() {
        let queue = AsyncQueue::test_postgres().await;
        let task = PoolTask {
            millis: 1000,
            cron: true,
        };
        let task = queue.insert_task(&task).await.unwrap();
        let workers = pool(&queue, Duration::from_millis(100)).start().await;
        wait_for_state(&queue, &task, FangTaskState::InProgress).await;

        assert!(workers.shutdown(Duration::from_secs(10)).await);

        let finished = queue.find_task_by_id(&task.id).await.unwrap();
        assert_eq!(FangTaskState::Finished, finished.state);
        // Its next run is queued, for next year
        assert_eq!(1, queue.remove_all_scheduled_tasks().await.unwrap());
    }

    #[tokio::test]
    async fn shutdown_wakes_a_sleeping_worker() {
        let queue = AsyncQueue::test_postgres().await;
        let workers = pool(&queue, Duration::from_secs(60)).start().await;
        // Lets the worker find no task and fall asleep
        tokio::time::sleep(Duration::from_millis(500)).await;

        assert!(workers.shutdown(Duration::from_secs(10)).await);
    }

    #[tokio::test]
    async fn shutdown_gives_up_after_the_grace_period() {
        let queue = AsyncQueue::test_postgres().await;
        let task = PoolTask {
            millis: 5000,
            cron: false,
        };
        let task = queue.insert_task(&task).await.unwrap();
        let workers = pool(&queue, Duration::from_millis(100)).start().await;
        wait_for_state(&queue, &task, FangTaskState::InProgress).await;

        assert!(!workers.shutdown(Duration::from_millis(100)).await);

        let running = queue.find_task_by_id(&task.id).await.unwrap();
        assert_eq!(FangTaskState::InProgress, running.state);
    }

    #[tokio::test]
    async fn dropping_the_handle_leaves_the_pool_running() {
        let queue = AsyncQueue::test_postgres().await;
        drop(pool(&queue, Duration::from_millis(100)).start().await);

        let task = PoolTask {
            millis: 0,
            cron: false,
        };
        let task = queue.insert_task(&task).await.unwrap();

        wait_for_state(&queue, &task, FangTaskState::Finished).await;
    }
}
