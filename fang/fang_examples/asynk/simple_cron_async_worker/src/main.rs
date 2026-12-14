use dotenvy::dotenv;
use fang::asynk::async_queue::AsyncQueue;
use fang::asynk::async_worker_pool::AsyncWorkerPool;
use simple_cron_async_worker::{MyCronTask, MyEveryNSecsCronTask};
use std::env;
use std::time::Duration;

#[tokio::main]
async fn main() {
    dotenv().ok();
    env_logger::init();
    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    log::info!("Starting...");
    let max_pool_size: u32 = 3;
    let mut queue = AsyncQueue::builder()
        .uri(database_url)
        .max_pool_size(max_pool_size)
        .build();

    queue.connect().await.unwrap();
    log::info!("Queue connected...");

    let task = MyEveryNSecsCronTask { every_n_secs: 30 };

    // Replaces the waiting runs of earlier versions of these tasks, like one with another `every_n_secs`
    queue
        .sync_cron_tasks(&[&MyCronTask {}, &task])
        .await
        .unwrap();

    log::info!(
        "Every {} seconds task scheduled from main ...",
        task.every_n_secs
    );

    let mut pool: AsyncWorkerPool<AsyncQueue> = AsyncWorkerPool::builder()
        .number_of_workers(10_u32)
        .queue(queue.clone())
        .build();

    log::info!("Pool created ...");

    pool.start().await;
    log::info!("Workers started ...");

    tokio::time::sleep(Duration::from_secs(100)).await;
}
