# xk6-mcp

A k6 extension for testing [Model Context Protocol (MCP)](https://modelcontextprotocol.io/introduction) servers.

> [!CAUTION]
> This extension is **experimental** and not officially supported by Grafana Labs.

## Installation

Building this extension requires Go 1.27.4 or later and k6 v2. It has been verified with k6 v2.4.0.
The extension negotiates the latest MCP protocol the server supports, up to 2026-07-28.

1. First, ensure you have [xk6](https://github.com/grafana/xk6) installed:
```bash
go install go.k6.io/xk6/cmd/xk6@latest
```

2. Build a k6 binary with the xk6-mcp extension:
```bash
xk6 build v2.4.0 --with github.com/dgzlopes/xk6-mcp \
  --replace github.com/gorilla/websocket=github.com/gorilla/websocket@v1.5.4-0.20240701034025-d67f41855da4 \
  --replace golang.org/x/crypto=golang.org/x/crypto@v0.60.0
```

The temporary overrides fix vulnerabilities in k6 dependencies until a k6 release includes fixes.

3. Import the mcp module in your script, at the top of your test script:
```javascript
import mcp from 'k6/x/mcp';
```

4. The built binary will be in your current directory. You can move it to your PATH or use it directly:
```bash
./k6 run script.js
```

## Example

> ⚠️ This example depends on [mcp-example-server](https://github.com/dgzlopes/mcp-example-server)   
> You can download the latest version from the releases page.

```javascript
import mcp from 'k6/x/mcp';

export default function () {
  // Initialize MCP Client with stdio transport
  const client = new mcp.StdioClient({
    path: './mcp-example-server',
  });

  // Check connection to MCP server
  console.log('MCP server running:', client.ping());

  // List all available tools
  console.log('Tools available:');
  const tools = client.listAllTools().tools;
  tools.forEach(tool => console.log(`  - ${tool.name}`));

  // List all available resources
  console.log('Resources available:');
  const resources = client.listAllResources().resources;
  resources.forEach(resource => console.log(`  - ${resource.uri}`));

  // List all available prompts
  console.log('Prompts available:');
  const prompts = client.listAllPrompts().prompts;
  prompts.forEach(prompt => console.log(`  - ${prompt.name}`));

  // Call a sample tool
  const toolResult = client.callTool({ name: 'greet', arguments: { name: 'Grafana k6' } });
  console.log(`Greet tool response: "${toolResult.content[0].text}"`);

  // Read a sample resource
  const resourceContent = client.readResource({ uri: 'embedded:info' });
  console.log(`Resource content: ${resourceContent.contents[0].text}`);

  // Get a sample prompt
  const prompt = client.getPrompt({ name: 'greet' });
  console.log(`Prompt: ${prompt.messages[0].content.text}`);
}
```

### F.A.Q.

### What about non-stdio transports?

Both SSE and Streamable HTTP are supported too! 

You can use them like this:

```javascript
// SSE
const client = new mcp.SSEClient({
    base_url: 'http://localhost:3002',
});

// Streamable HTTP
const client = new mcp.StreamableHTTPClient({
    base_url: 'http://localhost:3001',
});
```

#### What about protocol versions?

Clients negotiate the latest version both sides support.
Against a 2026-07-28 server, they use the stateless lifecycle and `server/discover`.
Older servers get the legacy `initialize` handshake.
SSE servers and stateful Streamable HTTP servers only speak 2025-11-25 and older.

Version 2026-07-28 removes `ping`, so `client.ping()` sends `server/discover` on those sessions.
`client.discover()` returns the server's supported versions, capabilities and identity on 2026-07-28 sessions.

Set `protocol_version` to test a specific version:

```javascript
const client = new mcp.StreamableHTTPClient({
    base_url: 'http://localhost:3001',
    protocol_version: '2025-11-25',
});
```

#### What about authentication?

SSE and Streamable HTTP clients send the `headers` option on every request.
Use it for bearer tokens, API keys, or any other header your server expects:

```javascript
const client = new mcp.StreamableHTTPClient({
    base_url: 'http://localhost:3001',
    headers: { Authorization: `Bearer ${__ENV.MCP_TOKEN}` },
});
```

#### What about timeouts?

Every client accepts a `timeout` option.
It bounds the connection and each request, and defaults to `60s`.
It takes milliseconds or a duration string:

```javascript
const client = new mcp.StreamableHTTPClient({
    base_url: 'http://localhost:3001',
    timeout: '10s',
});
```

#### What about pagination?

The extension offers two ways to list tools, resources, resource templates, and prompts:

```javascript
// With All: Handles pagination automatically
const allTools = client.listAllTools();
const allResources = client.listAllResources();
const allPrompts = client.listAllPrompts();
const allTemplates = client.listAllResourceTemplates();

// Without All: Requires manual pagination
const first = client.listTools()
const second = client.listTools({ cursor: first.next_cursor });
```

#### What about completions, subscriptions and logging?

```javascript
// Argument completion
const completion = client.complete({
    ref: { type: 'ref/prompt', name: 'greet' },
    argument: { name: 'name', value: 'Gra' },
});
console.log(completion.completion.values);

// Resource change notifications
client.subscribe({ uri: 'embedded:info' });
client.unsubscribe({ uri: 'embedded:info' });

// Server log level, before protocol 2026-07-28
client.setLoggingLevel({ level: 'info' });
```

From protocol 2026-07-28, `setLoggingLevel` throws.
Set the level on each request instead:

```javascript
client.callTool({
    name: 'greet',
    arguments: { name: 'k6' },
    _meta: { 'io.modelcontextprotocol/logLevel': 'info' },
});
```

Request parameters use the MCP field names, such as `_meta`, `cursor` and `inputResponses`.

#### What about sampling, elicitation and roots?

Servers can ask the client for an LLM completion, for user input, or for its filesystem roots.
The client answers every such request with the fixed value from its config:

```javascript
const client = new mcp.StreamableHTTPClient({
    base_url: 'http://localhost:3001',
    sampling: { role: 'assistant', model: 'k6', content: { type: 'text', text: 'Hello' } },
    elicitation: { action: 'accept', content: { name: 'k6' } },
    roots: [{ uri: 'file:///tmp', name: 'tmp' }],
});
```

The client only advertises sampling and elicitation when you configure them.
Protocol 2026-07-28 deprecates all three features, and carries them inside `callTool`, `getPrompt` and `readResource` round trips.

#### What about metrics?

The extension automatically tracks RED-style metrics for every MCP operation:

- `mcp_request_duration` (trend): Duration of each MCP request (in milliseconds).
- `mcp_request_count` (counter): Number of MCP requests made.
- `mcp_request_errors` (counter): Number of failed MCP requests.
- `mcp_notification_count` (counter): Number of notifications received from the server.

Each metric is tagged with:
- `method`: The MCP method called (e.g., `GetPrompt`, `ListTools`), or the notification received (e.g., `notifications/message`).
