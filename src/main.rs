mod message;
mod udp_server;
mod tcp_server;
mod webrtc_server;
mod websocket_proxy;

use message::Message;
use udp_server::UdpServer;
use tcp_server::TcpServer;
use webrtc_server::WebRtcServer;
use websocket_proxy::WebSocketProxy;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::time::{interval, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("🚀 Blazing Fast Server - Starting all protocols...\n");

    // Initialize servers on different ports
    let udp_server = Arc::new(UdpServer::new(3001).await?);
    let tcp_server = Arc::new(TcpServer::new(3002).await?);
    let webrtc_server = Arc::new(WebRtcServer::new(3003).await?);

    // Initialize WebSocket proxy for browser clients
    let ws_proxy = Arc::new(WebSocketProxy::new());
    ws_proxy.start_udp_proxy(8001).await?;
    ws_proxy.start_tcp_proxy(8002).await?;

    // Start listening on all servers
    udp_server.start().await;
    tcp_server.start().await;
    webrtc_server.start_signaling_server().await;

    println!("\n📡 Servers ready:");
    println!("  UDP:    0.0.0.0:3001");
    println!("  TCP:    0.0.0.0:3002");
    println!("  WebRTC: 0.0.0.0:3003 (signaling needed)");
    println!("\n🌐 WebSocket Proxies:");
    println!("  UDP Proxy: ws://localhost:8001");
    println!("  TCP Proxy: ws://localhost:8002\n");

    // Message sequence counter
    let sequence = Arc::new(AtomicU64::new(0));

    // Start high-frequency message generator
    let udp_clone = udp_server.clone();
    let tcp_clone = tcp_server.clone();
    let webrtc_clone = webrtc_server.clone();
    let ws_proxy_clone = ws_proxy.clone();
    let seq_clone = sequence.clone();

    tokio::spawn(async move {
        let mut interval = interval(Duration::from_millis(1)); // 1000 messages per second
        let mut message_id = 0u64;

        loop {
            interval.tick().await;

            let seq = seq_clone.fetch_add(1, Ordering::Relaxed);

            // Create a test payload with varying data
            let data = format!("msg_{}_seq_{}_time_{}",
                message_id,
                seq,
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros()
            ).into_bytes();

            // Broadcast to all protocols
            let udp_msg = Message::new(message_id, "UDP".to_string(), data.clone(), seq);
            let tcp_msg = Message::new(message_id, "TCP".to_string(), data.clone(), seq);
            let webrtc_msg = Message::new(message_id, "WebRTC".to_string(), data.clone(), seq);

            // Fire and forget broadcasts to native clients
            let _ = udp_clone.broadcast(udp_msg.clone()).await;
            let _ = tcp_clone.broadcast(tcp_msg.clone()).await;
            let _ = webrtc_clone.broadcast(webrtc_msg).await;

            // Also broadcast to WebSocket proxy clients
            let _ = ws_proxy_clone.broadcast_udp(udp_msg).await;
            let _ = ws_proxy_clone.broadcast_tcp(tcp_msg).await;

            message_id += 1;

            // Print stats every 1000 messages
            if message_id % 1000 == 0 {
                let udp_clients = udp_clone.get_client_count().await;
                let tcp_clients = tcp_clone.get_client_count().await;
                let webrtc_clients = webrtc_clone.get_client_count().await;
                let ws_udp_clients = ws_proxy_clone.get_udp_client_count().await;
                let ws_tcp_clients = ws_proxy_clone.get_tcp_client_count().await;

                println!("📊 Stats - Messages sent: {} | Native - UDP: {}, TCP: {}, WebRTC: {} | WebSocket - UDP: {}, TCP: {}",
                    message_id, udp_clients, tcp_clients, webrtc_clients, ws_udp_clients, ws_tcp_clients);
            }
        }
    });

    // Keep the server running
    println!("✅ Server running. Press Ctrl+C to stop.\n");
    tokio::signal::ctrl_c().await?;
    println!("\n👋 Shutting down...");

    Ok(())
}