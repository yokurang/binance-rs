use futures::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::protocol::Message;

pub async fn connect_ws_with_handler<F>(ws_url: String, mut handle: F)
where
    F: FnMut(&str, &Value, &str),
{
    println!("Connecting to {ws_url}...");
    let res = tokio_tungstenite::connect_async(ws_url.clone()).await;
    let (ws_stream, response) = match res {
        Ok(ok) => ok,
        Err(e) => {
            eprintln!("WebSocket connect error: {e}");
            eprintln!("If you see HTTP 3xx/4xx here, double-check the WS base and stream names.");
            return;
        }
    };

    println!("Connected");
    println!("Status: {}", response.status());
    for (header, header_value) in response.headers() {
        println!("{}: {:?}", header, header_value);
    }

    let (_write, mut read) = ws_stream.split();
    println!("Listening for messages...\n");

    while let Some(message) = read.next().await {
        match message {
            Ok(Message::Text(text)) => {
                match serde_json::from_str::<Value>(&text) {
                    Ok(v) => {
                        let stream = v.get("stream").and_then(|s| s.as_str()).unwrap_or("");
                        let data = v.get("data").cloned().unwrap_or_else(|| v.clone());
                        handle(stream, &data, &text);
                    }
                    Err(_) => eprintln!("JSON parse error: {}", text),
                }
            }
            Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_)) => {}
            Ok(Message::Close(_)) => {
                println!("Connection closed.");
                return;
            }
            Err(e) => {
                eprintln!("Error: {}", e);
                break;
            }
        }
    }
}
