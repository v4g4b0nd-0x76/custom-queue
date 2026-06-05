use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::{conf::load_conf, conn::new_conn, storage::Storage};

mod conf;
mod conn;
mod storage;
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conf = load_conf().await?;

    let cancel_token = CancellationToken::new();

    let storage = Arc::new(Storage::new(conf.storage_conf).await);
    // TODO: start snapshot service
    let conn_storage = Arc::clone(&storage);
    let conn = new_conn(
        conf.connection_mode,
        conf.listening_ports,
        conf.max_connection,
        conn_storage,
    );
    let conn_token = cancel_token.child_token();
    tokio::spawn(async move {
        match conn.start(conn_token).await {
            Err(err) => eprintln!("failed to start connection: {}", err),
            _ => {}
        }
    });

    // start accepting requests and access the requested memory locations using the memory cordiantor we have
    wait_for_shutdown().await;
    cancel_token.cancel();
    Ok(())
}

async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).unwrap();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = sigterm.recv() => {},
        }
    }
}
