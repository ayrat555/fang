use crate::queue::Queueable;
use crate::runnable::Runnable;
use crate::runnable::COMMON_TYPE;
use crate::FangError;
use crate::Finish;
use crate::Scheduled::*;
use crate::Task;
use crate::{RetentionMode, SleepParams};
use log::error;
use std::sync::mpsc;
use std::sync::mpsc::RecvTimeoutError;
use std::thread;
use std::time::Duration;
use typed_builder::TypedBuilder;

/// A executioner of tasks, it executes tasks only of one given task_type, it sleeps when they are
/// not tasks to be executed.
#[derive(TypedBuilder)]
pub struct Worker<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    #[builder(setter(into))]
    pub queue: BQueue,
    #[builder(default=COMMON_TYPE.to_string(), setter(into))]
    pub task_type: String,
    #[builder(default, setter(into))]
    pub sleep_params: SleepParams,
    #[builder(default, setter(into))]
    pub retention_mode: RetentionMode,
    /// See `WorkerPool::lease`
    #[builder(default, setter(into))]
    pub lease: Option<Duration>,
}

impl<BQueue> Worker<BQueue>
where
    BQueue: Queueable + Clone + Sync + Send + 'static,
{
    pub fn run(&self, task: &Task) -> Result<(), FangError> {
        let runnable: Box<dyn Runnable> = serde_json::from_value(task.metadata.clone()).unwrap();

        // Only a claim after an expired lease takes retries past `max_retries`
        let result = if task.retries > runnable.max_retries() {
            Err(FangError {
                description: "Its lease expired with no retries left".to_string(),
            })
        } else {
            match self.lease {
                Some(lease) => self.run_with_lease(task, &*runnable, lease),
                None => runnable.run(&self.queue),
            }
        };

        let finish = match &result {
            Ok(()) => match self.retention_mode {
                RetentionMode::KeepAll => Finish::Finished,
                RetentionMode::RemoveAll | RetentionMode::RemoveFinished => Finish::Removed,
            },
            Err(error) if task.retries < runnable.max_retries() => Finish::Retried {
                backoff_seconds: runnable.backoff(task.retries as u32),
                error_message: &error.description,
            },
            Err(error) => match self.retention_mode {
                RetentionMode::RemoveAll => Finish::Removed,
                RetentionMode::KeepAll | RetentionMode::RemoveFinished => Finish::Failed {
                    error_message: &error.description,
                },
            },
        };

        let next = match runnable.cron() {
            Some(CronPattern(_)) => Some(&*runnable),
            _ => None,
        };

        self.queue.finish_task(task, finish, next)?;

        Ok(())
    }

    /// Refreshes the task's lease several times per lease while it runs
    fn run_with_lease(
        &self,
        task: &Task,
        runnable: &dyn Runnable,
        lease: Duration,
    ) -> Result<(), FangError> {
        let (finished, refreshes) = mpsc::channel::<()>();

        thread::scope(|scope| {
            // Stops once `finished` drops, including when the task panics
            scope.spawn(move || {
                while let Err(RecvTimeoutError::Timeout) = refreshes.recv_timeout(lease / 3) {
                    if let Err(error) = self.queue.refresh_lease(task) {
                        error!(
                            "Failed to refresh the lease of task {}: {:?}",
                            task.id, error
                        );
                    }
                }
            });

            let result = runnable.run(&self.queue);
            drop(finished);
            result
        })
    }

    pub(crate) fn run_tasks(&mut self) -> Result<(), FangError> {
        loop {
            match self
                .queue
                .fetch_and_touch_task(self.task_type.clone(), self.lease)
            {
                Ok(Some(task)) => {
                    self.maybe_reset_sleep_period();

                    self.run(&task)?;
                }
                Ok(None) => {
                    self.sleep();
                }

                Err(error) => {
                    error!("Failed to fetch a task {:?}", error);

                    self.sleep();
                }
            };
        }
    }

    #[cfg(test)]
    pub fn run_tasks_until_none(&mut self) -> Result<u32, FangError> {
        let mut number_of_task_run = 0u32;

        loop {
            match self
                .queue
                .fetch_and_touch_task(self.task_type.clone(), self.lease)
            {
                Ok(Some(task)) => {
                    self.maybe_reset_sleep_period();

                    self.run(&task)?;
                    number_of_task_run += 1;
                }
                Ok(None) => {
                    return Ok(number_of_task_run);
                }
                Err(error) => {
                    error!("Failed to fetch a task {:?}", error);

                    self.sleep();
                }
            };
        }
    }

    pub fn maybe_reset_sleep_period(&mut self) {
        self.sleep_params.maybe_reset_sleep_period();
    }

    fn sleep(&mut self) {
        self.sleep_params.maybe_increase_sleep_period();

        thread::sleep(self.sleep_params.sleep_period);
    }
}

#[cfg(test)]
mod worker_tests {
    use super::RetentionMode;
    use super::Runnable;
    use super::Worker;
    use crate::queue::Queue;
    use crate::queue::Queueable;
    use crate::typetag;
    use crate::FangError;
    use crate::FangTaskState;
    use crate::Scheduled;
    use chrono::Utc;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct WorkerTaskTest {
        pub number: u16,
    }

    #[typetag::serde]
    impl Runnable for WorkerTaskTest {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            println!("the number is {}", self.number);

            Ok(())
        }

        fn task_type(&self) -> String {
            "worker_task".to_string()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct FailedTask {
        pub number: u16,
    }

    #[typetag::serde]
    impl Runnable for FailedTask {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            let message = format!("the number is {}", self.number);

            Err(FangError {
                description: message,
            })
        }

        fn max_retries(&self) -> i32 {
            0
        }

        fn task_type(&self) -> String {
            "F_task".to_string()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct RetryTask {
        pub number: u16,
    }

    #[typetag::serde]
    impl Runnable for RetryTask {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            let message = format!("Saving Pepe. Attempt {}", self.number);

            Err(FangError {
                description: message,
            })
        }

        fn max_retries(&self) -> i32 {
            2
        }

        fn task_type(&self) -> String {
            "Retry_task".to_string()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct TaskType1 {}

    #[typetag::serde]
    impl Runnable for TaskType1 {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            Ok(())
        }

        fn task_type(&self) -> String {
            "type1".to_string()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct TaskType2 {}

    #[typetag::serde]
    impl Runnable for TaskType2 {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            Ok(())
        }

        fn task_type(&self) -> String {
            "type2".to_string()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct TaskScheduled {}

    #[typetag::serde]
    impl Runnable for TaskScheduled {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            log::info!("WorkerAsyncTaskScheduled has been run");
            std::thread::sleep(std::time::Duration::from_millis(2050));
            Ok(())
        }

        fn task_type(&self) -> String {
            "type_scheduled".to_string()
        }

        fn cron(&self) -> Option<Scheduled> {
            let cron = "0/1 * * * * * *".to_string();
            Some(Scheduled::CronPattern(cron))
        }
    }

    #[derive(Serialize, Deserialize)]
    struct SlowTask {
        pub number: u16,
    }

    #[typetag::serde]
    impl Runnable for SlowTask {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            std::thread::sleep(std::time::Duration::from_secs(3));
            Ok(())
        }

        fn task_type(&self) -> String {
            "slow_lease".to_string()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct NoRetriesTask {
        pub number: u16,
    }

    #[typetag::serde]
    impl Runnable for NoRetriesTask {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            Ok(())
        }

        fn task_type(&self) -> String {
            "no_retries_lease".to_string()
        }

        fn max_retries(&self) -> i32 {
            0
        }
    }

    // Worker tests has to commit because the worker operations commits
    #[test]
    #[ignore]
    fn a_worker_refreshes_the_lease_of_a_running_task() {
        let lease = std::time::Duration::from_secs(1);
        let queue = Queue::builder()
            .connection_pool(Queue::connection_pool(3))
            .build();

        queue.insert_task(&SlowTask { number: 1 }).unwrap();

        let mut worker = Worker::<Queue>::builder()
            .queue(queue.clone())
            .task_type("slow_lease")
            .lease(lease)
            .build();

        let claimed_again = std::thread::scope(|scope| {
            let running = scope.spawn(|| worker.run_tasks_until_none());

            std::thread::sleep(std::time::Duration::from_secs(2));
            let claimed_again = queue
                .fetch_and_touch_task("slow_lease".to_string(), Some(lease))
                .unwrap();

            running.join().unwrap().unwrap();
            claimed_again
        });

        queue.remove_tasks_of_type("slow_lease").unwrap();

        assert_eq!(None, claimed_again, "the running task's lease expired");
    }

    #[test]
    #[ignore]
    fn a_task_whose_lease_expired_with_no_retries_left_is_failed() {
        let lease = std::time::Duration::from_secs(1);
        let queue = Queue::builder()
            .connection_pool(Queue::connection_pool(3))
            .build();

        let task = queue.insert_task(&NoRetriesTask { number: 1 }).unwrap();

        // A worker that stops after this claim
        queue
            .fetch_and_touch_task("no_retries_lease".to_string(), Some(lease))
            .unwrap()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_secs(2));

        let mut worker = Worker::<Queue>::builder()
            .queue(queue.clone())
            .task_type("no_retries_lease")
            .retention_mode(RetentionMode::KeepAll)
            .lease(lease)
            .build();
        worker.run_tasks_until_none().unwrap();

        let failed = queue.find_task_by_id(&task.id).unwrap();
        queue.remove_tasks_of_type("no_retries_lease").unwrap();

        assert_eq!(FangTaskState::Failed, failed.state);
        assert_eq!(
            Some("Its lease expired with no retries left".to_string()),
            failed.error_message
        );
    }

    // Worker tests has to commit because the worker operations commits
    #[test]
    #[ignore]
    fn executes_and_finishes_task() {
        let task = WorkerTaskTest { number: 10 };

        let pool = Queue::connection_pool(5);

        let queue = Queue::builder().connection_pool(pool).build();

        let worker = Worker::<Queue>::builder()
            .queue(queue)
            .retention_mode(RetentionMode::KeepAll)
            .task_type(task.task_type())
            .build();
        let mut pooled_connection = worker.queue.connection_pool.get().unwrap();

        let task = Queue::insert_query(&mut pooled_connection, &task, Utc::now()).unwrap();

        assert_eq!(FangTaskState::New, task.state);

        // this operation commits and thats why need to commit this test
        worker.run(&task).unwrap();

        let found_task = Queue::find_task_by_id_query(&mut pooled_connection, &task.id).unwrap();

        assert_eq!(FangTaskState::Finished, found_task.state);

        Queue::remove_tasks_of_type_query(&mut pooled_connection, "worker_task").unwrap();
    }

    #[test]
    #[ignore]
    fn executes_task_only_of_specific_type() {
        let task1 = TaskType1 {};
        let task2 = TaskType2 {};

        let pool = Queue::connection_pool(5);

        let queue = Queue::builder().connection_pool(pool).build();

        let mut worker = Worker::<Queue>::builder()
            .queue(queue)
            .task_type(task1.task_type())
            .retention_mode(RetentionMode::KeepAll)
            .build();

        let mut pooled_connection = worker.queue.connection_pool.get().unwrap();

        let task1 = Queue::insert_query(&mut pooled_connection, &task1, Utc::now()).unwrap();
        let task2 = Queue::insert_query(&mut pooled_connection, &task2, Utc::now()).unwrap();

        assert_eq!(FangTaskState::New, task1.state);
        assert_eq!(FangTaskState::New, task2.state);

        worker.run_tasks_until_none().unwrap();

        std::thread::sleep(std::time::Duration::from_millis(1000));

        let found_task1 = Queue::find_task_by_id_query(&mut pooled_connection, &task1.id).unwrap();
        assert_eq!(FangTaskState::Finished, found_task1.state);

        let found_task2 = Queue::find_task_by_id_query(&mut pooled_connection, &task2.id).unwrap();
        assert_eq!(FangTaskState::New, found_task2.state);

        Queue::remove_tasks_of_type_query(&mut pooled_connection, "type1").unwrap();
        Queue::remove_tasks_of_type_query(&mut pooled_connection, "type2").unwrap();
    }

    #[test]
    #[ignore]
    fn saves_error_for_failed_task() {
        let task = FailedTask { number: 10 };

        let pool = Queue::connection_pool(5);

        let queue = Queue::builder().connection_pool(pool).build();

        let worker = Worker::<Queue>::builder()
            .queue(queue)
            .retention_mode(RetentionMode::KeepAll)
            .task_type(task.task_type())
            .build();

        let mut pooled_connection = worker.queue.connection_pool.get().unwrap();

        let task = Queue::insert_query(&mut pooled_connection, &task, Utc::now()).unwrap();

        assert_eq!(FangTaskState::New, task.state);

        worker.run(&task).unwrap();

        let found_task = Queue::find_task_by_id_query(&mut pooled_connection, &task.id).unwrap();

        assert_eq!(FangTaskState::Failed, found_task.state);
        assert_eq!(
            "the number is 10".to_string(),
            found_task.error_message.unwrap()
        );

        Queue::remove_tasks_of_type_query(&mut pooled_connection, "F_task").unwrap();
    }

    #[test]
    #[ignore]
    fn retries_task() {
        let task = RetryTask { number: 10 };

        let pool = Queue::connection_pool(5);

        let queue = Queue::builder().connection_pool(pool).build();

        let mut worker = Worker::<Queue>::builder()
            .queue(queue)
            .retention_mode(RetentionMode::KeepAll)
            .task_type(task.task_type())
            .build();

        let mut pooled_connection = worker.queue.connection_pool.get().unwrap();

        let task = Queue::insert_query(&mut pooled_connection, &task, Utc::now()).unwrap();

        assert_eq!(FangTaskState::New, task.state);

        worker.run(&task).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(1000));

        let found_task = Queue::find_task_by_id_query(&mut pooled_connection, &task.id).unwrap();

        assert_eq!(FangTaskState::Retried, found_task.state);
        assert_eq!(1, found_task.retries);

        worker.run_tasks_until_none().unwrap();

        std::thread::sleep(std::time::Duration::from_millis(14000));

        worker.run_tasks_until_none().unwrap();

        let found_task = Queue::find_task_by_id_query(&mut pooled_connection, &task.id).unwrap();

        assert_eq!(FangTaskState::Failed, found_task.state);
        assert_eq!(2, found_task.retries);

        assert_eq!(
            "Saving Pepe. Attempt 10".to_string(),
            found_task.error_message.unwrap()
        );

        Queue::remove_tasks_of_type_query(&mut pooled_connection, "Retry_task").unwrap();
    }

    #[test]
    #[ignore]
    fn no_schedule_until_run() {
        let task = TaskScheduled {};

        let pool = Queue::connection_pool(5);

        let queue = Queue::builder().connection_pool(pool).build();

        let _task_1 = queue.schedule_task(&task).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(1020));

        let mut worker = Worker::<Queue>::builder()
            .queue(queue)
            .task_type(task.task_type())
            .build();

        let _n = worker.run_tasks_until_none().unwrap();

        //assert_eq!(n, 1u32);

        let task = worker
            .queue
            .fetch_and_touch_task(task.task_type(), None)
            .unwrap();
        assert_eq!(None, task);

        let mut pooled_connection = worker.queue.connection_pool.get().unwrap();

        Queue::remove_tasks_of_type_query(&mut pooled_connection, "type_scheduled").unwrap();
    }

    #[derive(Serialize, Deserialize)]
    struct EveryMinuteTask {
        pub number: u16,
    }

    #[typetag::serde]
    impl Runnable for EveryMinuteTask {
        fn run(&self, _queue: &dyn Queueable) -> Result<(), FangError> {
            Ok(())
        }

        fn task_type(&self) -> String {
            "every_minute".to_string()
        }

        fn cron(&self) -> Option<Scheduled> {
            Some(Scheduled::CronPattern("0 * * * * * *".to_string()))
        }
    }

    #[test]
    #[ignore]
    fn a_cron_task_queues_its_next_run_as_it_finishes() {
        let queue = Queue::builder()
            .connection_pool(Queue::connection_pool(1))
            .build();

        let task = queue.insert_task(&EveryMinuteTask { number: 1 }).unwrap();
        let claimed = queue
            .fetch_and_touch_task("every_minute".to_string(), None)
            .unwrap()
            .unwrap();

        let worker = Worker::<Queue>::builder()
            .queue(queue.clone())
            .task_type("every_minute")
            .retention_mode(RetentionMode::KeepAll)
            .build();
        worker.run(&claimed).unwrap();

        let finished = queue.find_task_by_id(&task.id).unwrap();
        let runs = queue.remove_tasks_of_type("every_minute").unwrap();

        assert_eq!(FangTaskState::Finished, finished.state);
        assert_eq!(2, runs, "the finished run and its next run");
    }
}
