// Connecting through the HTTP gateway's WebSocket, one snippet per client.
import type { ClientSlug } from "./client-examples";

export const webSocketExamples: Record<ClientSlug, string> = {
  rust: `// wss:// needs: ruvio-client = { version = "...", features = ["tls"] }
use ruvio_client::{Client, ClientOptions};

let mut db = Client::connect_with(ClientOptions {
    websocket_url: Some("ws://127.0.0.1:8080".to_owned()),
    password: Some("change-me".to_owned()),
    ..ClientOptions::default()
})?;`,
  csharp: `await using var connection = await RuvioConnection.ConnectAsync(new RuvioClientOptions
{
    WebSocketUrl = new Uri("ws://127.0.0.1:8080"),
    Password = "change-me",
});`,
  go: `c, err := ruvio.Connect(ctx, ruvio.Options{
	WebSocketURL: "ws://127.0.0.1:8080",
	Password:     "change-me",
})`,
  java: `RuvioOptions options = RuvioOptions.builder()
        .webSocketUrl("ws://127.0.0.1:8080")
        .password("change-me")
        .build();
RuvioClient<String, String> c = RuvioClient.connect(options);`,
  python: `client = ruvio.Ruvio.from_url("ws://127.0.0.1:8080", password="change-me")`,
  node: `import { createClient } from 'ruvio-client';

const c = createClient({ webSocketUrl: 'ws://127.0.0.1:8080', password: 'change-me' });`,
};
