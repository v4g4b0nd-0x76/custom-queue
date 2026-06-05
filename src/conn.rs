use core::fmt;
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use async_trait::async_trait;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, UdpSocket},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;

use crate::{conf::ConnectionMode, storage::Storage};

pub fn new_conn(
    connection_mode: ConnectionMode,
    listening_ports: Vec<usize>,
    max_connection: usize,
    storage: Arc<Storage>,
) -> Arc<Box<dyn Conn + Send + Sync>> {
    match connection_mode {
        ConnectionMode::TCP => Arc::new(Box::new(TcpConn::new(
            listening_ports,
            max_connection,
            storage,
        ))),
        ConnectionMode::UDP => Arc::new(Box::new(UdpConn::new(listening_ports, storage))),
    }
}

struct TcpConn {
    listening_ports: Vec<usize>,
    max_connection: usize,
    storage: Arc<Storage>,
}

impl TcpConn {
    fn new(listening_ports: Vec<usize>, max_connection: usize, storage: Arc<Storage>) -> Self {
        TcpConn {
            listening_ports,
            max_connection,
            storage,
        }
    }
}
const TCP_DEFAULT_BUFF_SIZE: usize = 1024;
#[async_trait]
impl Conn for TcpConn {
    async fn start(&self, cancel_token: CancellationToken) -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel::<Operation>(1000);

        let max_buf_size = Arc::new(AtomicUsize::new(2048));

        let active_connections = Arc::new(AtomicUsize::new(0));

        for &port in &self.listening_ports {
            let tx_clone = tx.clone();
            let cancel_clone = cancel_token.clone();
            let max_buf_size_clone = Arc::clone(&max_buf_size);
            let active_conn_clone = Arc::clone(&active_connections);
            let max_allowed_connections = self.max_connection;

            tokio::spawn(async move {
                let listener = TcpListener::bind(format!("0.0.0.0:{}", port))
                    .await
                    .unwrap();
                println!("TCP Server listening on port {}", port);

                loop {
                    tokio::select! {
                        _ = cancel_clone.cancelled() => break,


                        accept_res = listener.accept() => {
                            if let Ok((mut stream, addr)) = accept_res {
                                let current_active = active_conn_clone.load(Relaxed);


                                if current_active >= max_allowed_connections {
                                    eprintln!("Rejected TCP connection from {}: Max limits reached!", addr);
                                    drop(stream);
                                    continue;
                                }

                                active_conn_clone.fetch_add(1, Relaxed);
                                println!("Accepted TCP connection from {} ({}/{} active)", addr, current_active + 1, max_allowed_connections);

                                let tx_session = tx_clone.clone();
                                let cancel_session = cancel_clone.clone();
                                let max_buf_size_session = Arc::clone(&max_buf_size_clone);
                                let active_conn_session = Arc::clone(&active_conn_clone);


                                tokio::spawn(async move {
                                    let mut current_size = TCP_DEFAULT_BUFF_SIZE;

                                    let mut stream_buffer = Vec::with_capacity(current_size);
                                    let mut read_scratchpad = vec![0u8; current_size];

                                    loop {
                                        let atomic_size = max_buf_size_session.load(Relaxed);
                                        if atomic_size != current_size && atomic_size > 0 {
                                            current_size = atomic_size;
                                            read_scratchpad.resize(current_size, 0u8);
                                        }

                                        tokio::select! {
                                            _ = cancel_session.cancelled() => break,


                                            read_res = stream.read(&mut read_scratchpad) => {
                                                match read_res {
                                                    Ok(0) => {
                                                        println!("Connection closed by remote client: {}", addr);
                                                        break;
                                                    }
                                                    Ok(n) => {

                                                        stream_buffer.extend_from_slice(&read_scratchpad[..n]);


                                                        while !stream_buffer.is_empty() {
                                                            match parse_command(&stream_buffer) {
                                                                Ok((operation, consumed_bytes)) => {
                                                                    if let Err(mpsc::error::TrySendError::Full(_)) = tx_session.try_send(operation) {
                                                                        eprintln!("Dropped packet to maintain low latency payload lanes!");
                                                                    }

                                                                    stream_buffer.drain(..consumed_bytes);
                                                                }
                                                                Err(_) => {


                                                                    break;
                                                                }
                                                            }
                                                        }
                                                    }
                                                    Err(e) => {
                                                        eprintln!("Socket read error on client {}: {}", addr, e);
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    active_conn_session.fetch_sub(1, Relaxed);
                                    drop(stream);
                                });
                            }
                        }
                    }
                }
            });
        }

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    println!("Cancellation requested. Flushing remaining operations...");
                    rx.close();

                    let mut flush_buffer: VecDeque<Operation> = VecDeque::with_capacity(1000);
                    while let Some(op) = rx.recv().await {
                        flush_buffer.push_back(op);
                    }
                    for operation in flush_buffer.into_iter() {
                        let cmd = operation.command;
                        match self.storage.exec_op(operation) {
                            Err(err) => eprintln!("failed to apply {} operation: {}", cmd, err),
                            _ => {}
                        }
                    }
                    return Ok(());
                }

                Some(operation) = rx.recv() => {
                    let cmd = operation.command;
                    match self.storage.exec_op(operation) {
                        Err(err) => eprintln!("failed to apply {} operation: {}", cmd, err),
                        _ => {}
                    }
                }
            }
        }
    }
}

struct UdpConn {
    listening_ports: Vec<usize>,
    storage: Arc<Storage>,
}

impl UdpConn {
    fn new(listening_ports: Vec<usize>, storage: Arc<Storage>) -> Self {
        UdpConn {
            listening_ports,
            storage,
        }
    }
}
const UDP_DEFAULT_BUFF_SIZE: usize = 1024;
#[async_trait]
impl Conn for UdpConn {
    async fn start(&self, cancel_token: CancellationToken) -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel::<Operation>(1000);
        let max_buf_size = Arc::new(AtomicUsize::new(2048));

        for &port in &self.listening_ports {
            let tx_clone = tx.clone();
            let cancel_clone = cancel_token.clone();
            let max_buf_size_clone = Arc::clone(&max_buf_size);

            tokio::spawn(async move {
                let socket = UdpSocket::bind(format!("0.0.0.0:{}", port)).await.unwrap();
                let mut current_size = UDP_DEFAULT_BUFF_SIZE;
                let mut rec_buff = vec![0u8; current_size];

                loop {
                    let atomic_size = max_buf_size_clone.load(Relaxed);
                    if atomic_size != current_size && atomic_size > 0 {
                        current_size = atomic_size;
                        rec_buff.resize(current_size, 0u8);
                        println!("UDP reader adapted buffer size to {} bytes", current_size);
                    }

                    tokio::select! {
                        _ = cancel_clone.cancelled() => break,
                        res = socket.recv_from(&mut rec_buff) => {
                            if let Ok((n, _src)) = res {
                                match parse_command(&rec_buff[..n]) {
                                    Ok((operation, _)) => {
                                        if let Err(mpsc::error::TrySendError::Full(_)) = tx_clone.try_send(operation) {
                                            eprintln!("Dropped packet to maintain low latency!");
                                        }
                                    }
                                    Err(e) => eprintln!("Parser error: {}", e),
                                }
                            }
                        }
                    }
                }
            });
        }

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    println!("Cancellation requested. Flushing remaining operations...");
                    rx.close();

                    let mut flush_buffer: VecDeque<Operation> = VecDeque::with_capacity(1000);
                    while let Some(op) = rx.recv().await {
                        flush_buffer.push_back(op);
                    }
                    for operation in flush_buffer.into_iter() {
                        let cmd = operation.command;
                        match self.storage.exec_op(operation) {
                            Err(err) => eprintln!("failed to apply {} operation: {}", cmd ,err),
                            _ => {}
                        }
                    }

                    return Ok(());
                }


                Some(operation) = rx.recv() => {

                    let cmd = operation.command;
                    match self.storage.exec_op(operation) {
                        Err(err) => eprintln!("failed to apply {} operation: {}", cmd ,err),
                        _ => {}
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationCommand {
    Enqueue = 1,
    Dequeue = 2,
}
impl fmt::Display for OperationCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OperationCommand::Enqueue => write!(f, "enqueue"),
            OperationCommand::Dequeue => write!(f, "dequeue"),
        }
    }
}

impl TryFrom<i16> for OperationCommand {
    type Error = anyhow::Error;
    fn try_from(value: i16) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(OperationCommand::Enqueue),
            2 => Ok(OperationCommand::Dequeue),
            _ => Err(anyhow::anyhow!("Unknown command ID: {}", value)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchMode {
    All,
    Sized(usize),
}

#[derive(Debug, Clone)]
pub struct Operation {
    pub command: OperationCommand,
    pub fetch_mode: FetchMode,
    pub payload: Arc<[u8]>,
}

const HEADER_SIZE: usize = 8;

pub fn parse_command(buffer: &[u8]) -> anyhow::Result<(Operation, usize)> {
    if buffer.len() < HEADER_SIZE {
        return Err(anyhow::anyhow!("Buffer too short for header"));
    }

    let command_raw = i16::from_be_bytes(buffer[0..2].try_into().unwrap());
    let fetch_variant = i16::from_be_bytes(buffer[2..4].try_into().unwrap());
    let fetch_count = u16::from_be_bytes(buffer[4..6].try_into().unwrap()) as usize;
    let payload_len = u16::from_be_bytes(buffer[6..8].try_into().unwrap()) as usize;

    let command = OperationCommand::try_from(command_raw)?;

    let fetch_size = match fetch_variant {
        1 => FetchMode::All,
        2 => FetchMode::Sized(fetch_count),
        _ => FetchMode::All,
    };

    let total_expected_bytes = HEADER_SIZE + payload_len;
    if buffer.len() < total_expected_bytes {
        return Err(anyhow::anyhow!(
            "Incomplete stream: expected {} bytes, got {}",
            total_expected_bytes,
            buffer.len()
        ));
    }

    let payload = if command == OperationCommand::Enqueue && payload_len > 0 {
        Arc::from(&buffer[HEADER_SIZE..total_expected_bytes])
    } else {
        Arc::from([])
    };

    let op = Operation {
        command,
        fetch_mode: fetch_size,
        payload,
    };

    Ok((op, total_expected_bytes))
}

#[async_trait]
pub trait Conn: Send + Sync {
    async fn start(&self, cancel_token: CancellationToken) -> anyhow::Result<()>;
}
