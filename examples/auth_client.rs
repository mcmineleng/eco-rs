use tokio::net::TcpStream;
use tokio_tungstenite::{accept_hdr_async, tungstenite::Message};
use futures_util::{SinkExt, StreamExt};
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    info!("Testing TCP connection to economy server");
    
    // Create a TCP stream
    let stream = TcpStream::connect("127.0.0.1:8080").await?;
    
    // Create a WebSocket connection with authentication
    let ws_stream = accept_hdr_async(stream, |req: &http::Request<()>| {
        // Add authentication header
        let mut headers = req.headers().clone();
        headers.insert("Authorization", "Bearer super-secret-token-123".parse().unwrap());
        Ok(headers)
    }).await?;
    
    let (mut ws_stream, _) = ws_stream.split();
    
    // Send a currency.list request
    let list_request = r#"{
        "api_version": "1.0",
        "action": "currency.list",
        "data": {},
        "id": "test-1"
    }"#;
    
    info!("Sending request: {}", list_request);
    ws_stream.send(Message::Text(list_request.to_string())).await?;
    
    // Wait for response
    if let Some(Ok(Message::Text(response))) = ws_stream.next().await {
        info!("Received response: {}", response);
    } else {
        error!("No response received");
    }
    
    Ok(())
}