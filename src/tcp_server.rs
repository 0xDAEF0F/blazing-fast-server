use crate::message::Message;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncWriteExt, AsyncReadExt};
use tokio::sync::RwLock;
use std::collections::HashMap;

pub struct TcpServer {
    listener: Arc<TcpListener>,
    clients: Arc<RwLock<HashMap<SocketAddr, Arc<RwLock<TcpStream>>>>>,
    port: u16,
}

impl TcpServer {
    pub async fn new(port: u16) -> anyhow::Result<Self> {
        let addr = format!("0.0.0.0:{}", port);
        let listener = TcpListener::bind(&addr).await?;

        // Set TCP_NODELAY on the listener for lower latency
        println!("TCP Server listening on {}", addr);

        Ok(Self {
            listener: Arc::new(listener),
            clients: Arc::new(RwLock::new(HashMap::new())),
            port,
        })
    }

    pub async fn start(&self) {
        let listener = self.listener.clone();
        let clients = self.clients.clone();

        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, addr)) => {
                        // Disable Nagle's algorithm for lower latency
                        stream.set_nodelay(true).unwrap_or_else(|e| {
                            eprintln!("Failed to set TCP_NODELAY: {}", e);
                        });

                        // Store the client
                        let stream = Arc::new(RwLock::new(stream));
                        clients.write().await.insert(addr, stream.clone());

                        println!("TCP client connected: {}", addr);

                        // Send confirmation
                        {
                            let mut stream_write = stream.write().await;
                            let _ = stream_write.write_all(b"TCP_CONNECTED\n").await;
                        }

                        // Handle client disconnection
                        let clients_clone = clients.clone();
                        let stream_monitor = stream.clone();
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 1024];
                            loop {
                                let mut stream = stream_monitor.write().await;
                                match stream.read(&mut buf).await {
                                    Ok(0) => {
                                        // Client disconnected
                                        println!("TCP client disconnected: {}", addr);
                                        clients_clone.write().await.remove(&addr);
                                        break;
                                    }
                                    Ok(_) => {
                                        // Keep reading to detect disconnect
                                    }
                                    Err(e) => {
                                        eprintln!("TCP read error: {}", e);
                                        clients_clone.write().await.remove(&addr);
                                        break;
                                    }
                                }
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("TCP accept error: {}", e);
                    }
                }
            }
        });
    }

    pub async fn broadcast(&self, message: Message) -> anyhow::Result<()> {
        let data = message.to_bytes();
        let clients = self.clients.read().await;

        // Add length prefix for framing (4 bytes, little endian)
        let len = (data.len() as u32).to_le_bytes();
        let mut frame = Vec::with_capacity(4 + data.len());
        frame.extend_from_slice(&len);
        frame.extend_from_slice(&data);

        let mut disconnected = Vec::new();

        for (addr, stream) in clients.iter() {
            let mut stream = stream.write().await;
            if let Err(e) = stream.write_all(&frame).await {
                eprintln!("Failed to send to TCP client {}: {}", addr, e);
                disconnected.push(*addr);
            }
        }

        // Clean up disconnected clients
        if !disconnected.is_empty() {
            drop(clients); // Release read lock
            let mut clients = self.clients.write().await;
            for addr in disconnected {
                clients.remove(&addr);
            }
        }

        Ok(())
    }

    pub fn get_client_count(&self) -> impl std::future::Future<Output = usize> + '_ {
        async move {
            self.clients.read().await.len()
        }
    }
}