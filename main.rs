use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{tungstenite::protocol::Message, client_async};
use async_socks5::{connect, Auth};
use tokio::net::TcpStream;
use native_tls::TlsConnector;
use tokio_native_tls::TlsConnector as TokioTlsConnector;
#[tokio::main]
async fn main() {
    let proxy_addr = "185.199.22.1:1080";
    let proxy_auth = Auth::new("user123", "pass456");
    let target_token = "21742452331589258212133124564560000000000000000000000000000000000000000000000";
    let ws_url = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
    let host = "ws-subscriptions-clob.polymarket.com";
    println!("🚀 Starting Bot with Secure Proxy Support...");
    loop {
        println!("--------------------------------------------------");
        println!("🛰️  Connecting to Proxy: {}...", proxy_addr);
        let mut socket = match TcpStream::connect(proxy_addr).await {
            Ok(s) => s,
            Err(e) => {
                println!("Proxy Unreachable: {}. Retrying in 10s...", e);
                sleep(Duration::from_secs(10)).await;
                continue;
            }
        };
        if let Err(e) = connect(&mut socket, (host, 443), Some(proxy_auth.clone())).await {
            println!("SOCKS5 Handshake Failed: {}. Retrying...", e);
            sleep(Duration::from_secs(10)).await;
            continue;
        }
        let tls_builder = TlsConnector::builder().build().expect("Failed to build TLS");
        let tokio_tls = TokioTlsConnector::from(tls_builder);
        let tls_stream = match tokio_tls.connect(host, socket).await {
            Ok(s) => s,
            Err(e) => {
                println!(" TLS Encryption Failed: {}. Retrying...", e);
                sleep(Duration::from_secs(10)).await;
                continue;
            }
        };
        println!("Proxy Secured! Opening WebSocket..");
        match client_async(ws_url, tls_stream).await {
            Ok((ws_stream, _)) => {
                println!(" WebSocket Open! Subscribing...");
                let (mut write, mut read) = ws_stream.split();
                let subscribe_msg = json!({
                    "type": "market",
                    "assets": [target_token]
                });
                if write.send(Message::Text(subscribe_msg.to_string().into())).await.is_ok() {
                    while let Some(msg) = read.next().await {
                        match msg {
                            Ok(Message::Text(text)) => println!("⚡ TICK: {}", text),
                            Ok(Message::Ping(_)) => {
                                let _ = write.send(Message::Pong(vec![].into())).await;
                            }
                            Err(e) => {
                                println!("⚠️ Stream Error: {}. Reconnecting...", e);
                                break;
                            }
                            _ => (),
                        }
                    }
                }
            }
            Err(e) => {
                println!("❌ WebSocket Handshake over Proxy Failed: {}", e);
                sleep(Duration::from_secs(10)).await;
            }
        }
    }
}
