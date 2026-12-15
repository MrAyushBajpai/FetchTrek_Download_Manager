#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::error::Error;

use fetchtrek_daemon::{DaemonConfig, DaemonEngine};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = DaemonConfig::default();
    let engine = DaemonEngine::start(config).await?;

    // Wait for OS termination signal (Ctrl+C) or IPC Shutdown command
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = engine.wait_for_shutdown() => {
            // Brief yield so the IPC ShuttingDown response flushes cleanly before sockets close
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }

    // Graceful shutdown
    engine.shutdown().await?;

    Ok(())
}
