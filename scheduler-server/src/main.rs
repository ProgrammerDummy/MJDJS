mod background;
mod integration_test;
mod scheduler_state;
mod service;
mod worker;
mod worker_service;

use scheduler_core::proto::{
    scheduler_service_server::SchedulerServiceServer, worker_service_server::WorkerServiceServer,
};

use crate::{service::MySchedulerService, worker_service::MyWorkerService};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    //RUST_LOG sets the level (default: info)
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        //no colour codes when stdout is redirected to a file, so logs stay greppable
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    let addr = std::env::var("SCHEDULER_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_string())
        .parse()?;

    let scheduler_service = MySchedulerService::new();
    let worker_service = MyWorkerService::new(scheduler_service.scheduler_state.clone());

    println!("scheduler-server listening on: {addr}");

    tokio::spawn(background::run_retry_queue_monitor(
        scheduler_service.scheduler_state.clone(),
    ));
    tokio::spawn(background::run_death_detector(
        scheduler_service.scheduler_state.clone(),
    ));

    tonic::transport::Server::builder()
        .add_service(SchedulerServiceServer::new(scheduler_service))
        .add_service(WorkerServiceServer::new(worker_service))
        .serve(addr)
        .await?;

    Ok(())
}
