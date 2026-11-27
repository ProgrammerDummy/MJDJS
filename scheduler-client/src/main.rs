//! scheduler-client: the command-line client for SchedulerService.
//!
//! Every command talks to one scheduler over gRPC and exits with a code a script can branch on:
//!
//!   0  success
//!   1  not found (the job id does not exist)
//!   2  server error (any other gRPC error, including "could not connect" and "unimplemented")
//!   3  validation error (bad arguments, rejected by this CLI or by the server as INVALID_ARGUMENT)
//!   4  timeout (no answer within --timeout)
//!
//! Output is written for scripts first. In the default `plain` format the first word of every line
//! is the thing a script needs: `submit` prints only the new job id, and `status` prints the state
//! name first (`succeeded result=200 ...`), so `cut -d' ' -f1` gives the state. `--output json`
//! prints one JSON object per command instead. Errors go to stderr, never stdout.

use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use scheduler_core::proto::{
    self, job_status, retry_policy, scheduler_service_client::SchedulerServiceClient,
};
use tonic::transport::Channel;

#[derive(Parser)]
#[command(
    name = "scheduler-client",
    about = "Submit and inspect jobs on a scheduler-server"
)]
struct Cli {
    /// Address of the scheduler-server
    #[arg(long, global = true, default_value = "127.0.0.1:50051")]
    scheduler_addr: String,

    /// Output format
    #[arg(long, global = true, value_enum, default_value_t = Output::Plain)]
    output: Output,

    /// Seconds to wait for the connection and for each RPC before giving up (exit code 4)
    #[arg(long, global = true, default_value_t = 5)]
    timeout: u64,

    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum Output {
    Plain,
    Json,
}

#[derive(Subcommand)]
enum Command {
    /// Submit a job. Prints the new job id.
    Submit {
        /// Job type; a worker must have an executor registered under this name (e.g. "sleep")
        #[arg(long = "type")]
        job_type: String,

        /// Payload passed to the executor (for "sleep": milliseconds to sleep)
        #[arg(long, default_value_t = 0)]
        payload: u64,

        /// Priority, 1 (lowest) to 10 (highest)
        #[arg(long, default_value_t = 5)]
        priority: u64,

        /// Retry a failed job up to this many times with exponential backoff. Omit for no retries.
        #[arg(long)]
        retry_max: Option<u32>,

        /// First retry delay in ms (doubles each retry, capped at 60s). Only used with --retry-max.
        #[arg(long, default_value_t = 1000, requires = "retry_max")]
        retry_base_ms: u64,
    },

    /// Print a job's current state.
    Status {
        /// Job id, as printed by `submit`
        job_id: String,
    },

    /// Cancel a job.
    Cancel {
        /// Job id, as printed by `submit`
        job_id: String,
    },
}

/// A failure, already mapped to the exit code and the message for stderr.
struct Failure {
    code: u8,
    message: String,
}

impl Failure {
    fn validation(message: impl Into<String>) -> Self {
        Failure {
            code: 3,
            message: message.into(),
        }
    }

    fn timeout(what: &str, secs: u64) -> Self {
        Failure {
            code: 4,
            message: format!("timed out after {secs}s waiting for {what}"),
        }
    }

    fn from_status(status: tonic::Status) -> Self {
        let code = match status.code() {
            tonic::Code::NotFound => 1,
            tonic::Code::InvalidArgument => 3,
            tonic::Code::DeadlineExceeded => 4,
            _ => 2,
        };
        Failure {
            code,
            message: format!("{:?}: {}", status.code(), status.message()),
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    // clap exits with code 2 on bad arguments, which this CLI uses for "server error",
    // so parse errors are remapped to 3 (validation). --help and --version still exit 0.
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(e) => {
            let _ = e.print();
            return if e.use_stderr() {
                ExitCode::from(3)
            } else {
                ExitCode::SUCCESS
            };
        }
    };

    match run(&cli).await {
        Ok(line) => {
            println!("{line}");
            ExitCode::SUCCESS
        }
        Err(failure) => {
            eprintln!("error: {}", failure.message);
            ExitCode::from(failure.code)
        }
    }
}

async fn run(cli: &Cli) -> Result<String, Failure> {
    let timeout = Duration::from_secs(cli.timeout);

    // validate before connecting, so a typo fails fast with exit 3 even if the server is down
    let request = match &cli.command {
        Command::Submit {
            job_type,
            payload,
            priority,
            retry_max,
            retry_base_ms,
        } => {
            if !(1..=10).contains(priority) {
                return Err(Failure::validation(format!(
                    "--priority must be 1-10, got {priority}"
                )));
            }
            if job_type.is_empty() {
                return Err(Failure::validation("--type must not be empty"));
            }
            Request::Submit(Box::new(submit_request(
                job_type,
                *payload,
                *priority,
                *retry_max,
                *retry_base_ms,
            )))
        }
        Command::Status { job_id } => Request::Status(parse_job_id(job_id)?),
        Command::Cancel { job_id } => Request::Cancel(parse_job_id(job_id)?),
    };

    let mut client = connect(&cli.scheduler_addr, timeout).await?;

    match request {
        Request::Submit(job) => {
            let response = rpc(timeout, cli.timeout, "SubmitJob", client.submit_job(*job)).await?;
            let id = uuid::Uuid::from_slice(&response.id).map_err(|_| Failure {
                code: 2,
                message: "server returned an invalid job id".into(),
            })?;
            Ok(match cli.output {
                Output::Plain => id.to_string(),
                Output::Json => format!("{{\"id\":\"{id}\"}}"),
            })
        }

        Request::Status(id) => {
            let request = proto::JobIdRequest {
                id: id.as_bytes().to_vec(),
            };
            let status = rpc(
                timeout,
                cli.timeout,
                "GetJobStatus",
                client.get_job_status(request),
            )
            .await?;
            Ok(format_status(id, status, cli.output))
        }

        Request::Cancel(id) => {
            let request = proto::JobIdRequest {
                id: id.as_bytes().to_vec(),
            };
            rpc(
                timeout,
                cli.timeout,
                "CancelJob",
                client.cancel_job(request),
            )
            .await?;
            Ok(match cli.output {
                Output::Plain => format!("cancel requested {id}"),
                Output::Json => format!("{{\"id\":\"{id}\",\"cancel_requested\":true}}"),
            })
        }
    }
}

enum Request {
    Submit(Box<proto::Job>),
    Status(uuid::Uuid),
    Cancel(uuid::Uuid),
}

fn parse_job_id(raw: &str) -> Result<uuid::Uuid, Failure> {
    uuid::Uuid::parse_str(raw)
        .map_err(|e| Failure::validation(format!("invalid job id `{raw}`: {e}")))
}

/// Builds the Job message SubmitJob takes.
///
/// SubmitJob takes a whole `Job` rather than a dedicated request message, and the server's
/// conversion requires `id` to be a valid UUID and `state` to be set, even though it overwrites
/// both (new_submitted mints the id, sets Queued, zeroes the counters). So this sends a nil id
/// and Queued. A dedicated SubmitJobRequest would remove the need for placeholder fields.
fn submit_request(
    job_type: &str,
    payload: u64,
    priority: u64,
    retry_max: Option<u32>,
    retry_base_ms: u64,
) -> proto::Job {
    let policy = match retry_max {
        None => retry_policy::Policy::NoRetry(proto::NoRetry {}),
        Some(max_attempts) => {
            retry_policy::Policy::ExponentialBackoff(retry_policy::ExponentialBackoff {
                base_ms: retry_base_ms,
                multiplier: 2.0,
                max_attempts,
                max_delay_ms: 60_000,
            })
        }
    };

    proto::Job {
        id: uuid::Uuid::nil().as_bytes().to_vec(),
        job_type: job_type.to_string(),
        payload,
        priority,
        state: Some(proto::JobStatus {
            state: Some(job_status::State::Queued(job_status::Queued {})),
        }),
        retry_policy: Some(proto::RetryPolicy {
            policy: Some(policy),
        }),
        ..Default::default()
    }
}

async fn connect(
    addr: &str,
    timeout: Duration,
) -> Result<SchedulerServiceClient<Channel>, Failure> {
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .map_err(|e| Failure::validation(format!("invalid --scheduler-addr `{addr}`: {e}")))?
        .connect_timeout(timeout);

    match tokio::time::timeout(timeout, endpoint.connect()).await {
        Ok(Ok(channel)) => Ok(SchedulerServiceClient::new(channel)),
        Ok(Err(e)) => Err(Failure {
            code: 2,
            message: format!("could not connect to {addr}: {e}"),
        }),
        Err(_) => Err(Failure::timeout(
            &format!("a connection to {addr}"),
            timeout.as_secs(),
        )),
    }
}

/// Runs one RPC with a deadline and unwraps the response.
async fn rpc<T>(
    timeout: Duration,
    secs: u64,
    name: &str,
    call: impl std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T, Failure> {
    match tokio::time::timeout(timeout, call).await {
        Ok(Ok(response)) => Ok(response.into_inner()),
        Ok(Err(status)) => Err(Failure::from_status(status)),
        Err(_) => Err(Failure::timeout(name, secs)),
    }
}

fn format_status(id: uuid::Uuid, status: proto::JobStatus, output: Output) -> String {
    use job_status::State;

    // (state name, extra fields as (key, value, value_is_string))
    let (name, fields): (&str, Vec<(&str, String, bool)>) = match status.state {
        Some(State::Queued(_)) => ("queued", vec![]),
        Some(State::Running(r)) => (
            "running",
            vec![
                ("worker", uuid_or_raw(&r.worker_id), true),
                ("started_at", r.started_at.to_string(), false),
            ],
        ),
        Some(State::Succeeded(s)) => (
            "succeeded",
            vec![
                ("result", s.result.to_string(), false),
                ("completed_at", s.completed_at.to_string(), false),
            ],
        ),
        Some(State::Failed(f)) => ("failed", vec![("error", f.error.to_string(), false)]),
        Some(State::Retrying(r)) => {
            let ms = r
                .retry_after
                .map(|d| d.seconds as i128 * 1000 + d.nanos as i128 / 1_000_000)
                .unwrap_or(0);
            ("retrying", vec![("retry_after_ms", ms.to_string(), false)])
        }
        Some(State::Deadlettered(d)) => ("dead_lettered", vec![("reason", d.reason, true)]),
        Some(State::Abandoned(a)) => (
            "abandoned",
            vec![
                ("reason", a.reason, true),
                ("abandoned_at", a.abandoned_at.to_string(), false),
            ],
        ),
        None => ("unknown", vec![]),
    };

    match output {
        Output::Plain => {
            let mut line = name.to_string();
            for (key, value, is_string) in fields {
                if is_string && value.contains(' ') {
                    line.push_str(&format!(" {key}={value:?}"));
                } else {
                    line.push_str(&format!(" {key}={value}"));
                }
            }
            line
        }
        Output::Json => {
            let mut obj = format!("{{\"id\":\"{id}\",\"state\":\"{name}\"");
            for (key, value, is_string) in fields {
                if is_string {
                    obj.push_str(&format!(",\"{key}\":{}", json_string(&value)));
                } else {
                    obj.push_str(&format!(",\"{key}\":{value}"));
                }
            }
            obj.push('}');
            obj
        }
    }
}

fn uuid_or_raw(bytes: &[u8]) -> String {
    match uuid::Uuid::from_slice(bytes) {
        Ok(id) => id.to_string(),
        Err(_) => format!("{bytes:?}"),
    }
}

/// A JSON string literal, escaped per RFC 8259.
fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
