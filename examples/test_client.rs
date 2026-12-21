use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    info!("Testing TCP connection to economy server");
    
    let ws_url = "ws://127.0.0.1:8080";
    let (mut ws_stream, _) = connect_async(ws_url).await?;
    
    // Send a currency.list request
    let list_request = r#"{
        "api_version": "2.0",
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