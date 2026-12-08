package compare

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/grafana/sobek"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sirupsen/logrus"
	"go.k6.io/k6/v2/js/common"
	"go.k6.io/k6/v2/js/modulestest"
	"go.k6.io/k6/v2/lib"
	"go.k6.io/k6/v2/metrics"
)

func testServer() *mcp.Server { return newTestServer(nil) }

func newTestServer(opts *mcp.ServerOptions) *mcp.Server {
	if opts == nil {
		opts = &mcp.ServerOptions{}
	}
	opts.CompletionHandler = func(_ context.Context, req *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
		return &mcp.CompleteResult{Completion: mcp.CompletionResultDetails{Values: []string{req.Params.Argument.Value + "6"}}}, nil
	}
	opts.SubscribeHandler = func(context.Context, *mcp.SubscribeRequest) error { return nil }
	opts.UnsubscribeHandler = func(context.Context, *mcp.UnsubscribeRequest) error { return nil }
	server := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1"}, opts)
	server.AddResourceTemplate(&mcp.ResourceTemplate{Name: "file", URITemplate: "file:///{path}"}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: req.Params.URI, Text: "content"}}}, nil
	})
	mcp.AddTool(server, &mcp.Tool{Name: "greet"}, func(_ context.Context, _ *mcp.CallToolRequest, args struct {
		Name string `json:"name"`
	}) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "Hello " + args.Name}}}, nil, nil
	})
	mcp.AddTool(server, &mcp.Tool{Name: "params"}, func(_ context.Context, req *mcp.CallToolRequest, _ map[string]any) (*mcp.CallToolResult, any, error) {
		b, err := json.Marshal(req.Params)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}, nil, err
	})
	// ask uses multi round-trip requests, which the SDK bridges to server
	// requests for legacy clients.
	mcp.AddTool(server, &mcp.Tool{Name: "ask"}, func(ctx context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
		responses := req.Params.InputResponses
		if len(responses) == 0 {
			return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{
				"sample": &mcp.CreateMessageParams{MaxTokens: 1, Messages: []*mcp.SamplingMessage{{Role: "user", Content: &mcp.TextContent{Text: "hi"}}}},
				"elicit": &mcp.ElicitParams{Message: "name?", RequestedSchema: map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}}}},
				"roots":  &mcp.ListRootsParams{},
			}}, nil, nil
		}
		if err := req.Session.Log(ctx, &mcp.LoggingMessageParams{Level: "info", Data: "asked"}); err != nil {
			return nil, nil, err
		}
		// The SDK may hand a sampling response over in its tools-capable form.
		var sampled string
		switch r := responses["sample"].(type) {
		case *mcp.CreateMessageResult:
			sampled = r.Content.(*mcp.TextContent).Text
		case *mcp.CreateMessageWithToolsResult:
			sampled = r.Content[0].(*mcp.TextContent).Text
		}
		elicited := responses["elicit"].(*mcp.ElicitResult)
		roots := responses["roots"].(*mcp.ListRootsResult)
		text := fmt.Sprintf("%s %s %s %v", sampled, elicited.Action, elicited.Content["name"], roots.Roots[0].URI)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil, nil
	})
	mcp.AddTool(server, &mcp.Tool{Name: "wait"}, func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
		<-ctx.Done()
		return nil, nil, ctx.Err()
	})
	return server
}

func streamable(server *mcp.Server) http.Handler {
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
}

func sse(server *mcp.Server) http.Handler {
	return mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return server }, nil)
}

// runScript runs code against a fresh VU, with the URL of handler in the url
// global, and returns the samples it emitted.
func runScript(t *testing.T, handler http.Handler, code string) chan metrics.SampleContainer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	rt, _, samples := newTestRuntime(t, ctx)
	httpServer := httptest.NewServer(handler)
	t.Cleanup(httpServer.Close)
	if err := rt.Set("url", httpServer.URL); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RunString(code); err != nil {
		t.Fatal(err)
	}
	return samples
}

func TestClientMethods(t *testing.T) {
	t.Parallel()
	for name, handler := range map[string]http.Handler{
		"Legacy":    streamable(testServer()),
		"Stateless": mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return testServer() }, &mcp.StreamableHTTPOptions{Stateless: true}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runScript(t, handler, `
        const stateless = `+fmt.Sprint(name == "Stateless")+`;
        const client = new StreamableHTTPClient({base_url: url});
        const page = client.listResourceTemplates({});
        if (page.resource_templates.length !== 1) throw new Error("listResourceTemplates failed: " + JSON.stringify(page));
        const all = client.listAllResourceTemplates({}).resource_templates;
        if (all.length !== 1 || all[0].uri_template !== "file:///{path}") throw new Error("listAllResourceTemplates failed: " + JSON.stringify(all));
        if (client.readResource({uri: "file:///a"}).contents[0].text !== "content") throw new Error("template read failed");
        const completion = client.complete({ref: {type: "ref/resource", uri: "file:///{path}"}, argument: {name: "path", value: "k"}});
        if (completion.completion.values[0] !== "k6") throw new Error("complete failed: " + JSON.stringify(completion));
        const sent = JSON.parse(client.callTool({name: "params", arguments: {a: 1}, _meta: {"example.com/key": "value"}}).content[0].text);
        if (sent._meta["example.com/key"] !== "value" || "name" in sent._meta || "arguments" in sent._meta) throw new Error("bad _meta: " + JSON.stringify(sent));
        try {
          client.setLoggingLevel({level: "info"});
          if (stateless) throw new Error("setLoggingLevel worked on a stateless session");
        } catch (e) {
          if (!stateless || !String(e).includes("io.modelcontextprotocol/logLevel")) throw e;
        }
        client.subscribe({uri: "file:///a"});
        client.unsubscribe({uri: "file:///a"});`)
		})
	}
}

func TestTimeout(t *testing.T) {
	t.Parallel()
	runScript(t, streamable(testServer()), `
    for (const timeout of [0, "-1s", "soon"]) {
      try {
        new StreamableHTTPClient({base_url: url, timeout});
        throw new Error("accepted timeout " + timeout);
      } catch (e) {
        if (!String(e).includes("invalid timeout")) throw e;
      }
    }
    const client = new StreamableHTTPClient({base_url: url, timeout: "200ms"});
    const start = Date.now();
    try {
      client.callTool({name: "wait"});
      throw new Error("slow call succeeded");
    } catch (e) {
      if (!String(e).includes("deadline exceeded")) throw e;
    }
    if (Date.now() - start > 5000) throw new Error("timeout ignored");
    if (client.callTool({name: "greet", arguments: {name: "k6"}}).content[0].text !== "Hello k6") throw new Error("client unusable after timeout");`)
}

func TestMCPServer(t *testing.T) {
	if os.Getenv("MCP_TEST_SERVER") != "1" {
		return
	}
	if err := testServer().Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		t.Fatal(err)
	}
	os.Exit(0)
}

// newTestRuntime returns a runtime exposing the module exports to a VU in its run phase.
func newTestRuntime(t *testing.T, ctx context.Context) (*sobek.Runtime, *metrics.Registry, chan metrics.SampleContainer) {
	t.Helper()
	registry := metrics.NewRegistry()
	rt := sobek.New()
	rt.SetFieldNameMapper(common.FieldNameMapper{})
	vu := &modulestest.VU{CtxField: ctx, RuntimeField: rt, InitEnvField: &common.InitEnvironment{TestPreInitState: &lib.TestPreInitState{Registry: registry, Logger: logrus.New()}}}
	instance := (&MCP{}).NewModuleInstance(vu)
	vu.InitEnvField = nil
	samples := make(chan metrics.SampleContainer, 100)
	vu.StateField = &lib.State{Dialer: &net.Dialer{}, Samples: samples, Tags: lib.NewVUStateTags(registry.RootTagSet())}
	for name, constructor := range instance.Exports().Named {
		if err := rt.Set(name, constructor); err != nil {
			t.Fatal(err)
		}
	}
	return rt, registry, samples
}

// requestMethods drains samples and returns the method tag of each mcp_request_count sample.
func requestMethods(samples chan metrics.SampleContainer) []string {
	var methods []string
	for {
		select {
		case container := <-samples:
			for _, sample := range container.GetSamples() {
				if sample.Metric.Name == "mcp_request_count" {
					method, _ := sample.Tags.Get("method")
					methods = append(methods, method)
				}
			}
		default:
			return methods
		}
	}
}

func TestClients(t *testing.T) {
	server := testServer()
	emptyServer := mcp.NewServer(&mcp.Implementation{Name: "empty", Version: "1"}, nil)
	legacyServer := newTestServer(&mcp.ServerOptions{SupportedProtocolVersions: []string{"2025-06-18"}})
	stateless := func(server *mcp.Server) http.Handler {
		return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true})
	}
	for _, tc := range []struct {
		name      string
		transport string
		handler   http.Handler
		options   string
		empty     bool
		version   string
	}{
		{"SSE", "SSEClient", sse(server), "", false, "2025-11-25"},
		{"StreamableHTTP", "StreamableHTTPClient", streamable(server), "", false, "2025-11-25"},
		{"StatelessStreamableHTTP", "StreamableHTTPClient", stateless(server), "", false, "2026-07-28"},
		{"LegacyServer", "StreamableHTTPClient", stateless(legacyServer), "", false, "2025-06-18"},
		{"PinnedVersion", "StreamableHTTPClient", stateless(server), `protocol_version: "2025-11-25"`, false, "2025-11-25"},
		{"EmptyServer", "StreamableHTTPClient", stateless(emptyServer), "", true, "2026-07-28"},
		{"Stdio", "StdioClient", nil, "", false, "2026-07-28"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rt, registry, samples := newTestRuntime(t, ctx)
			config := fmt.Sprintf(`{path: %q, args: ["-test.run=^TestMCPServer$"], env: {MCP_TEST_SERVER: "1"}, %s}`, os.Args[0], tc.options)
			if tc.handler != nil {
				httpServer := httptest.NewServer(tc.handler)
				t.Cleanup(httpServer.Close)
				config = fmt.Sprintf(`{base_url: %q, %s}`, httpServer.URL, tc.options)
			}
			_, err := rt.RunString(fmt.Sprintf(`var client = new %s(%s);
     if (!client.ping()) throw new Error("ping failed");
     let tools = client.listAllTools({}).tools;
     if (%t) {
       for (const list of [tools, client.listAllResources({}).resources, client.listAllPrompts({}).prompts]) {
         if (!Array.isArray(list) || list.length !== 0) throw new Error("empty list must be an array");
       }
     } else {
       if (!tools.some(tool => tool.name === "greet")) throw new Error("list failed");
       let result = client.callTool({name: "greet", arguments: {name: "k6"}});
       if (result.content[0].text !== "Hello k6") throw new Error("call failed");
     }`, tc.transport, config, tc.empty))
			if err != nil {
				t.Fatal(err)
			}
			var client *Client
			if err := rt.ExportTo(rt.Get("client"), &client); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.session.Close() }()
			if got := client.session.InitializeResult().ProtocolVersion; got != tc.version {
				t.Fatalf("negotiated protocol %s, want %s", got, tc.version)
			}
			if client.metrics.RequestDuration != registry.Get("mcp_request_duration") ||
				client.metrics.RequestCount != registry.Get("mcp_request_count") ||
				client.metrics.RequestErrors != registry.Get("mcp_request_errors") {
				t.Fatal("client metrics belong to a different registry")
			}
			wantMethods := []string{"Ping", "ListAllTools", "CallTool"}
			if tc.empty {
				wantMethods = []string{"Ping", "ListAllTools", "ListAllResources", "ListAllPrompts"}
			}
			if got := requestMethods(samples); !slices.Equal(got, wantMethods) {
				t.Fatalf("recorded methods %v, want %v", got, wantMethods)
			}
			cancel()
			done := make(chan struct{})
			go func() {
				_ = client.session.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("session did not close after VU cancellation")
			}
		})
	}
}

func TestHeaders(t *testing.T) {
	t.Parallel()
	for name, handler := range map[string]http.Handler{"SSEClient": sse(testServer()), "StreamableHTTPClient": streamable(testServer())} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			authenticated := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("X-Tenant") != "k6" {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				handler.ServeHTTP(w, r)
			})
			runScript(t, authenticated, fmt.Sprintf(`
        try {
          new %[1]s({base_url: url, timeout: "5s"});
          throw new Error("connected without headers");
        } catch (e) {
          if (String(e).includes("without headers")) throw e;
        }
        const client = new %[1]s({base_url: url, headers: {Authorization: "Bearer secret", "x-tenant": "k6"}});
        if (!client.ping()) throw new Error("ping failed");
        if (client.callTool({name: "greet", arguments: {name: "k6"}}).content[0].text !== "Hello k6") throw new Error("call failed");`, name))
		})
	}
}

func TestDiscover(t *testing.T) {
	t.Parallel()
	runScript(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return testServer() }, &mcp.StreamableHTTPOptions{Stateless: true}), `
    const result = new StreamableHTTPClient({base_url: url}).discover();
    if (!result.supported_versions.includes("2026-07-28")) throw new Error("discover failed: " + JSON.stringify(result));
    if (!result.capabilities.tools) throw new Error("missing tools capability");
    try {
      new StreamableHTTPClient({base_url: url, protocol_version: "2025-11-25"}).discover();
      throw new Error("discover worked on a legacy session");
    } catch (e) {
      if (!String(e).includes("only supported in protocol version")) throw e;
    }`)
}

func TestServerRequests(t *testing.T) {
	t.Parallel()
	for name, handler := range map[string]http.Handler{
		"Legacy":    streamable(testServer()),
		"Stateless": mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return testServer() }, &mcp.StreamableHTTPOptions{Stateless: true}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			samples := runScript(t, handler, `
        const stateless = `+fmt.Sprint(name == "Stateless")+`;
        const client = new StreamableHTTPClient({
          base_url: url,
          sampling: {role: "assistant", model: "k6", content: {type: "text", text: "sampled"}},
          elicitation: {action: "accept", content: {name: "k6"}},
          roots: [{uri: "file:///tmp", name: "tmp"}],
        });
        if (!stateless) client.setLoggingLevel({level: "info"});
        const params = {name: "ask"};
        if (stateless) params._meta = {"io.modelcontextprotocol/logLevel": "info"};
        const text = client.callTool(params).content[0].text;
        if (text !== "sampled accept k6 file:///tmp") throw new Error("server requests failed: " + text);`)
			// Notifications arrive on SDK goroutines, possibly after the call returns.
			deadline := time.Now().Add(5 * time.Second)
			for {
				select {
				case container := <-samples:
					for _, sample := range container.GetSamples() {
						if method, _ := sample.Tags.Get("method"); sample.Metric.Name == "mcp_notification_count" && method == "notifications/message" {
							return
						}
					}
				case <-time.After(time.Until(deadline)):
					t.Fatal("log notification not counted")
				}
			}
		})
	}
}
