use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    mbx::cli::main_entry().await
}
