use crate::queue::Queueable;
use crate::runnable::COMMON_TYPE;
use crate::worker::Worker;
use crate::FangError;
use crate::RetentionMode;
use crate::SleepParams;
use log::error;
use log::info;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;
use typed_builder::TypedBuilder;

#[derive(Clone, TypedBuilder)]
pub struct WorkerPool<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    /// the AsyncWorkerPool uses a queue to control the tasks that will be executed.
    #[builder(setter(into))]
    pub queue: BQueue,
    /// sleep_params controls how much time a worker will sleep while waiting for tasks
    /// execute.
    #[builder(setter(into), default)]
    pub sleep_params: SleepParams,
    /// retention_mode controls if  tasks should be persisted after execution
    #[builder(setter(into), default)]
    pub retention_mode: RetentionMode,
    /// the number of workers of the AsyncWorkerPool.
    #[builder(setter(into))]
    pub number_of_workers: u32,
    /// The type of tasks that will be executed by `AsyncWorkerPool`.
    #[builder(setter(into), default=COMMON_TYPE.into())]
    pub task_type: String,
}

#[derive(Clone, TypedBuilder)]
pub struct WorkerThread<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    pub name: String,
    pub restarts: u64,
    pub worker_pool: WorkerPool<BQueue>,
    #[builder(default, setter(skip))]
    pub(crate) shutdown: Arc<Shutdown>,
}

/// Shared by a started `WorkerPool`'s workers and its handle
#[derive(Default)]
pub(crate) struct Shutdown {
    state: Mutex<ShutdownState>,
    changed: Condvar,
}

#[derive(Default)]
struct ShutdownState {
    requested: bool,
    running_workers: u32,
}

/// Shuts down the workers of a started `WorkerPool`. Dropping it leaves them running.
pub struct WorkerPoolHandle {
    shutdown: Arc<Shutdown>,
}

#[derive(Clone)]
pub struct WorkerParams {
    pub retention_mode: Option<RetentionMode>,
    pub sleep_params: Option<SleepParams>,
    pub task_type: Option<String>,
}

impl<BQueue> WorkerPool<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    /// Starts the configured number of workers
    /// This is necessary in order to execute tasks.
    /// The returned handle shuts them down.
    pub fn start(&mut self) -> Result<WorkerPoolHandle, FangError> {
        let shutdown = Arc::new(Shutdown::default());
        for idx in 1..self.number_of_workers + 1 {
            let name = format!("worker_{}{idx}", self.task_type);

            let worker_thread = WorkerThread {
                name,
                restarts: 0,
                worker_pool: self.clone(),
                shutdown: shutdown.clone(),
            };

            shutdown.state().running_workers += 1;
            worker_thread.spawn()?;
        }
        Ok(WorkerPoolHandle { shutdown })
    }
}

impl Shutdown {
    fn state(&self) -> MutexGuard<'_, ShutdownState> {
        // Nothing panics while holding the lock
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn is_requested(&self) -> bool {
        self.state().requested
    }

    /// Sleeps for `period`, or until a shutdown is requested
    pub(crate) fn sleep(&self, period: Duration) {
        drop(
            self.changed
                .wait_timeout_while(self.state(), period, |state| !state.requested),
        );
    }
}

impl WorkerPoolHandle {
    /// Stops the workers from claiming more tasks, and waits up to `grace` for their running tasks
    /// to finish. Returns whether every worker stopped in time. A worker still running a task then
    /// stops once the task finishes, so a process that exits first leaves the task `in_progress`.
    pub fn shutdown(self, grace: Duration) -> bool {
        let mut state = self.shutdown.state();
        state.requested = true;
        self.shutdown.changed.notify_all();

        let (state, _) = self
            .shutdown
            .changed
            .wait_timeout_while(state, grace, |state| state.running_workers > 0)
            .unwrap_or_else(PoisonError::into_inner);
        state.running_workers == 0
    }
}

impl<BQueue> WorkerThread<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    fn spawn(self) -> Result<(), FangError> {
        info!(
            "starting a worker thread {}, number of restarts {}",
            self.name, self.restarts
        );

        let builder = thread::Builder::new().name(self.name.clone());

        builder
            .spawn(move || {
                let mut worker: Worker<BQueue> = Worker {
                    queue: self.worker_pool.queue.clone(),
                    task_type: self.worker_pool.task_type.clone(),
                    retention_mode: self.worker_pool.retention_mode.clone(),
                    sleep_params: self.worker_pool.sleep_params.clone(),
                    shutdown: self.shutdown.clone(),
                };

                // Run worker
                if let Err(error) = worker.run_tasks() {
                    error!(
                        "Error executing tasks in worker '{}': {:?}",
                        self.name, error
                    );
                }
            })
            .map_err(FangError::from)?;

        Ok(())
    }
}

impl<BQueue> Drop for WorkerThread<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    fn drop(&mut self) {
        let mut state = self.shutdown.state();
        if state.requested {
            state.running_workers -= 1;
            self.shutdown.changed.notify_all();
        } else {
            drop(state);
            self.restarts += 1;

            error!(
                "Worker {} stopped. Restarting. The number of restarts {}",
                self.name, self.restarts,
            );

            self.clone().spawn().unwrap();
        }
    }
}

#[cfg(test)]
mod worker_pool_tests {
    use super::WorkerPool;
    use crate::queue::Queue;
    use crate::queue::Queueable;
    use crate::runnable::Runnable;
    use crate::typetag;
    use crate::FangError;
    use crate::FangTaskState;
    use crate::RetentionMode;
    use crate::Scheduled;
    use crate::SleepParams;
    use crate::Task;
    use serde::{Deserialize, Serialize};
    use std::thread;
    use std::time::{Duration, Instant};

    /// Runs for `millis`, and recurs once a year if `cron`. Each test has its own `task_type`,
    /// since they share a database.
    #[derive(Serialize, Deserialize)]
    struct PoolTask {
        task_type: String,
        millis: u64,
        cron: bool,
    }

    #[typetag::serde]
    impl Runnable for PoolTask {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            thread::sleep(Duration::from_millis(self.millis));
            Ok(())
        }

        fn task_type(&self) -> String {
            self.task_type.clone()
        }

        fn cron(&self) -> Option<Scheduled> {
            self.cron
                .then(|| Scheduled::CronPattern("0 0 0 1 1 * *".to_string()))
        }
    }

    fn queue() -> Queue {
        Queue::builder()
            .connection_pool(Queue::connection_pool(5))
            .build()
    }

    fn pool(queue: &Queue, task_type: &str, sleep_period: Duration) -> WorkerPool<Queue> {
        WorkerPool::builder()
            .queue(queue.clone())
            .number_of_workers(1_u32)
            .task_type(task_type)
            .retention_mode(RetentionMode::KeepAll)
            .sleep_params(SleepParams {
                sleep_period,
                max_sleep_period: sleep_period,
                min_sleep_period: sleep_period,
                sleep_step: Duration::ZERO,
            })
            .build()
    }

    fn wait_for_state(queue: &Queue, task: &Task, state: FangTaskState) {
        for _ in 0..100 {
            if queue.find_task_by_id(&task.id).unwrap().state == state {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
        panic!("task {} never reached {state:?}", task.id);
    }

    // Worker pool tests commit, like the worker tests
    #[test]
    #[ignore]
    fn shutdown_lets_the_running_task_finish() {
        let queue = queue();
        let task = PoolTask {
            task_type: "pool_finish".to_string(),
            millis: 1000,
            cron: true,
        };
        let task = queue.insert_task(&task).unwrap();
        let workers = pool(&queue, "pool_finish", Duration::from_millis(100))
            .start()
            .unwrap();
        wait_for_state(&queue, &task, FangTaskState::InProgress);

        assert!(workers.shutdown(Duration::from_secs(10)));

        let finished = queue.find_task_by_id(&task.id).unwrap();
        assert_eq!(FangTaskState::Finished, finished.state);
        // The finished run and its next run, for next year
        assert_eq!(2, queue.remove_tasks_of_type("pool_finish").unwrap());
    }

    #[test]
    #[ignore]
    fn shutdown_wakes_a_sleeping_worker() {
        let queue = queue();
        let workers = pool(&queue, "pool_sleep", Duration::from_secs(60))
            .start()
            .unwrap();
        // Lets the worker find no task and fall asleep
        thread::sleep(Duration::from_millis(500));

        let started = Instant::now();
        assert!(workers.shutdown(Duration::from_secs(10)));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    #[ignore]
    fn shutdown_gives_up_after_the_grace_period() {
        let queue = queue();
        let task = PoolTask {
            task_type: "pool_grace".to_string(),
            millis: 5000,
            cron: false,
        };
        let task = queue.insert_task(&task).unwrap();
        let workers = pool(&queue, "pool_grace", Duration::from_millis(100))
            .start()
            .unwrap();
        wait_for_state(&queue, &task, FangTaskState::InProgress);

        assert!(!workers.shutdown(Duration::from_millis(100)));

        let running = queue.find_task_by_id(&task.id).unwrap();
        assert_eq!(FangTaskState::InProgress, running.state);
        queue.remove_tasks_of_type("pool_grace").unwrap();
    }

    #[test]
    #[ignore]
    fn dropping_the_handle_leaves_the_pool_running() {
        let queue = queue();
        drop(
            pool(&queue, "pool_drop", Duration::from_millis(100))
                .start()
                .unwrap(),
        );

        let task = PoolTask {
            task_type: "pool_drop".to_string(),
            millis: 0,
            cron: false,
        };
        let task = queue.insert_task(&task).unwrap();

        wait_for_state(&queue, &task, FangTaskState::Finished);
        queue.remove_tasks_of_type("pool_drop").unwrap();
    }
}
