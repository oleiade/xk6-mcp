package compare

import (
	"context"
	"crypto/tls"
	"fmt"
	"iter"
	"net/http"
	"os"
	"os/exec"
	"time"

	"github.com/grafana/sobek"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sirupsen/logrus"
	"go.k6.io/k6/v2/js/common"
	"go.k6.io/k6/v2/js/modules"
	"go.k6.io/k6/v2/lib/types"
	"go.k6.io/k6/v2/metrics"
)

func init() {
	modules.Register("k6/x/mcp", new(MCP))
}

// MCP is the root module struct
type MCP struct{}

// NewModuleInstance initializes a new module instance
func (*MCP) NewModuleInstance(vu modules.VU) modules.Instance {
	env := vu.InitEnv()

	logger := env.Logger.WithField("component", "xk6-mcp")

	mcp_request_duration, _ := env.Registry.NewMetric("mcp_request_duration", metrics.Trend)
	mcp_request_count, _ := env.Registry.NewMetric("mcp_request_count", metrics.Counter)
	mcp_request_errors, _ := env.Registry.NewMetric("mcp_request_errors", metrics.Counter)

	mcpMetrics := &mcpMetrics{
		RequestDuration: mcp_request_duration,
		RequestCount:    mcp_request_count,
		RequestErrors:   mcp_request_errors,
	}

	mcpMetrics.TagsAndMeta = &metrics.TagsAndMeta{
		Tags: env.Registry.RootTagSet(),
	}

	return &MCPInstance{
		vu:      vu,
		logger:  logger,
		metrics: mcpMetrics,
	}
}

// MCPInstance represents an instance of the MCP module
type MCPInstance struct {
	vu      modules.VU
	logger  logrus.FieldLogger
	metrics *mcpMetrics
}

type mcpMetrics struct {
	RequestDuration *metrics.Metric
	RequestCount    *metrics.Metric
	RequestErrors   *metrics.Metric

	TagsAndMeta *metrics.TagsAndMeta
}

// ClientConfig represents the configuration for the MCP client
type ClientConfig struct {
	// Stdio
	Path  string
	Args  []string
	Env   map[string]string
	Debug bool

	// SSE and Streamable HTTP
	BaseURL string
	Headers map[string]string

	// ProtocolVersion pins the MCP protocol version. Defaults to the latest
	// version both peers support.
	ProtocolVersion string

	// Timeout bounds the connection and each request. It takes milliseconds or
	// a duration string such as "10s". Defaults to 60s.
	Timeout any
}

const defaultTimeout = 60 * time.Second

// Client wraps an MCP client session
type Client struct {
	session *mcp.ClientSession

	vu      modules.VU
	metrics *mcpMetrics
	timeout time.Duration
}

// Exports defines the JavaScript-accessible functions
func (m *MCPInstance) Exports() modules.Exports {
	return modules.Exports{
		Named: map[string]interface{}{
			"StdioClient":          m.newStdioClient,
			"SSEClient":            m.newSSEClient,
			"StreamableHTTPClient": m.newStreamableHTTPClient,
		},
	}
}

func (m *MCPInstance) newStdioClient(c sobek.ConstructorCall, rt *sobek.Runtime) *sobek.Object {
	var cfg ClientConfig
	if err := rt.ExportTo(c.Argument(0), &cfg); err != nil {
		common.Throw(rt, fmt.Errorf("invalid config: %w", err))
	}

	cmd := exec.Command(cfg.Path, cfg.Args...)
	for k, v := range cfg.Env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, v))
	}

	if cfg.Debug {
		cmd.Stderr = os.Stderr
	}

	return m.connect(rt, &mcp.CommandTransport{Command: cmd}, cfg)
}

func (m *MCPInstance) newSSEClient(c sobek.ConstructorCall, rt *sobek.Runtime) *sobek.Object {
	var cfg ClientConfig
	if err := rt.ExportTo(c.Argument(0), &cfg); err != nil {
		common.Throw(rt, fmt.Errorf("invalid config: %w", err))
	}

	return m.connect(rt, &mcp.SSEClientTransport{
		Endpoint:   cfg.BaseURL,
		HTTPClient: m.newk6HTTPClient(cfg.Headers),
	}, cfg)
}

func (m *MCPInstance) newStreamableHTTPClient(c sobek.ConstructorCall, rt *sobek.Runtime) *sobek.Object {
	var cfg ClientConfig
	if err := rt.ExportTo(c.Argument(0), &cfg); err != nil {
		common.Throw(rt, fmt.Errorf("invalid config: %w", err))
	}

	return m.connect(rt, &mcp.StreamableClientTransport{
		Endpoint:   cfg.BaseURL,
		HTTPClient: m.newk6HTTPClient(cfg.Headers),
	}, cfg)
}

func (m *MCPInstance) newk6HTTPClient(headers map[string]string) *http.Client {
	var tlsConfig *tls.Config
	if m.vu.State().TLSConfig != nil {
		tlsConfig = m.vu.State().TLSConfig.Clone()
		tlsConfig.NextProtos = []string{"http/1.1"}
	}

	var transport http.RoundTripper = &http.Transport{
		DialContext:       m.vu.State().Dialer.DialContext,
		Proxy:             http.ProxyFromEnvironment,
		TLSClientConfig:   tlsConfig,
		DisableKeepAlives: m.vu.State().Options.NoConnectionReuse.ValueOrZero() || m.vu.State().Options.NoVUConnectionReuse.ValueOrZero(),
	}
	if len(headers) > 0 {
		h := http.Header{}
		for k, v := range headers {
			h.Set(k, v)
		}
		transport = headerTransport{base: transport, headers: h}
	}

	return &http.Client{Transport: transport}
}

// headerTransport adds fixed headers, such as Authorization, to every request.
type headerTransport struct {
	base    http.RoundTripper
	headers http.Header
}

func (t headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, v := range t.headers {
		r.Header[k] = v
	}
	return t.base.RoundTrip(r)
}

func (m *MCPInstance) connect(rt *sobek.Runtime, transport mcp.Transport, cfg ClientConfig) *sobek.Object {
	timeout := defaultTimeout
	if cfg.Timeout != nil {
		var err error
		if timeout, err = types.GetDurationValue(cfg.Timeout); err != nil || timeout <= 0 {
			common.Throw(rt, fmt.Errorf("invalid timeout %v: must be a positive duration", cfg.Timeout))
		}
	}

	// The session keeps using ctx after Connect, so stop the timer instead of
	// using context.WithTimeout.
	ctx, cancel := context.WithCancel(m.vu.Context())
	timer := time.AfterFunc(timeout, cancel)

	client := mcp.NewClient(&mcp.Implementation{Name: "k6", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, transport, &mcp.ClientSessionOptions{ProtocolVersion: cfg.ProtocolVersion})
	timer.Stop()
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
		_ = session.Close()
	}
	if err != nil {
		cancel()
		common.Throw(rt, fmt.Errorf("connection error: %w", err))
	}
	context.AfterFunc(m.vu.Context(), func() {
		cancel()
		_ = session.Close()
	})

	return rt.ToValue(&Client{session: session, vu: m.vu, metrics: m.metrics, timeout: timeout}).ToObject(rt)
}

// call runs one MCP request bound to the VU context and records its metrics.
func call[R any](c *Client, method string, fn func(context.Context) (R, error)) (R, error) {
	ctx, cancel := context.WithTimeout(c.vu.Context(), c.timeout)
	defer cancel()
	start := time.Now()
	res, err := fn(ctx)
	pushRequestMetrics(c, method, time.Since(start), err)
	return res, err
}

// listAll drains a paginated SDK iterator into a non-nil slice.
func listAll[T any](c *Client, method string, items func(context.Context) iter.Seq2[*T, error]) ([]T, error) {
	return call(c, method, func(ctx context.Context) ([]T, error) {
		all := []T{}
		for item, err := range items(ctx) {
			if err != nil {
				return nil, err
			}
			if item != nil {
				all = append(all, *item)
			}
		}
		return all, nil
	})
}

// statelessProtocolVersion is the first MCP version without ping and with server/discover.
const statelessProtocolVersion = "2026-07-28"

// Ping reports whether the server answers. Protocol 2026-07-28 removed ping,
// so on those sessions it sends server/discover, the stateless round trip.
func (c *Client) Ping() bool {
	_, err := call(c, "Ping", func(ctx context.Context) (any, error) {
		if c.session.InitializeResult().ProtocolVersion >= statelessProtocolVersion {
			return c.session.Discover(ctx, &mcp.DiscoverParams{})
		}
		return nil, c.session.Ping(ctx, &mcp.PingParams{})
	})
	return err == nil
}

// Discover asks the server for its versions, capabilities and identity.
// It needs protocol 2026-07-28 or later.
func (c *Client) Discover() (*mcp.DiscoverResult, error) {
	return call(c, "Discover", func(ctx context.Context) (*mcp.DiscoverResult, error) {
		return c.session.Discover(ctx, &mcp.DiscoverParams{})
	})
}

func (c *Client) ListTools(r mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
	return call(c, "ListTools", func(ctx context.Context) (*mcp.ListToolsResult, error) {
		return c.session.ListTools(ctx, &r)
	})
}

type ListAllToolsParams struct {
	Meta mcp.Meta
}

type ListAllToolsResult struct {
	Tools []mcp.Tool
}

func (c *Client) ListAllTools(r ListAllToolsParams) (*ListAllToolsResult, error) {
	tools, err := listAll(c, "ListAllTools", func(ctx context.Context) iter.Seq2[*mcp.Tool, error] {
		return c.session.Tools(ctx, &mcp.ListToolsParams{Meta: r.Meta})
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list tools: %w", err)
	}
	return &ListAllToolsResult{Tools: tools}, nil
}

func (c *Client) CallTool(r mcp.CallToolParams) (*mcp.CallToolResult, error) {
	return call(c, "CallTool", func(ctx context.Context) (*mcp.CallToolResult, error) {
		return c.session.CallTool(ctx, &r)
	})
}

func (c *Client) ListResources(r mcp.ListResourcesParams) (*mcp.ListResourcesResult, error) {
	return call(c, "ListResources", func(ctx context.Context) (*mcp.ListResourcesResult, error) {
		return c.session.ListResources(ctx, &r)
	})
}

func (c *Client) ReadResource(r mcp.ReadResourceParams) (*mcp.ReadResourceResult, error) {
	return call(c, "ReadResource", func(ctx context.Context) (*mcp.ReadResourceResult, error) {
		return c.session.ReadResource(ctx, &r)
	})
}

func (c *Client) ListPrompts(r mcp.ListPromptsParams) (*mcp.ListPromptsResult, error) {
	return call(c, "ListPrompts", func(ctx context.Context) (*mcp.ListPromptsResult, error) {
		return c.session.ListPrompts(ctx, &r)
	})
}

func (c *Client) GetPrompt(r mcp.GetPromptParams) (*mcp.GetPromptResult, error) {
	return call(c, "GetPrompt", func(ctx context.Context) (*mcp.GetPromptResult, error) {
		return c.session.GetPrompt(ctx, &r)
	})
}

type ListAllResourcesParams struct {
	Meta mcp.Meta
}

type ListAllResourcesResult struct {
	Resources []mcp.Resource
}

func (c *Client) ListAllResources(r ListAllResourcesParams) (*ListAllResourcesResult, error) {
	resources, err := listAll(c, "ListAllResources", func(ctx context.Context) iter.Seq2[*mcp.Resource, error] {
		return c.session.Resources(ctx, &mcp.ListResourcesParams{Meta: r.Meta})
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list resources: %w", err)
	}
	return &ListAllResourcesResult{Resources: resources}, nil
}

type ListAllPromptsParams struct {
	Meta mcp.Meta
}

type ListAllPromptsResult struct {
	Prompts []mcp.Prompt
}

func (c *Client) ListAllPrompts(r ListAllPromptsParams) (*ListAllPromptsResult, error) {
	prompts, err := listAll(c, "ListAllPrompts", func(ctx context.Context) iter.Seq2[*mcp.Prompt, error] {
		return c.session.Prompts(ctx, &mcp.ListPromptsParams{Meta: r.Meta})
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list prompts: %w", err)
	}
	return &ListAllPromptsResult{Prompts: prompts}, nil
}

func (c *Client) ListResourceTemplates(r mcp.ListResourceTemplatesParams) (*mcp.ListResourceTemplatesResult, error) {
	return call(c, "ListResourceTemplates", func(ctx context.Context) (*mcp.ListResourceTemplatesResult, error) {
		return c.session.ListResourceTemplates(ctx, &r)
	})
}

type ListAllResourceTemplatesParams struct {
	Meta mcp.Meta
}

type ListAllResourceTemplatesResult struct {
	ResourceTemplates []mcp.ResourceTemplate
}

func (c *Client) ListAllResourceTemplates(r ListAllResourceTemplatesParams) (*ListAllResourceTemplatesResult, error) {
	templates, err := listAll(c, "ListAllResourceTemplates", func(ctx context.Context) iter.Seq2[*mcp.ResourceTemplate, error] {
		return c.session.ResourceTemplates(ctx, &mcp.ListResourceTemplatesParams{Meta: r.Meta})
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list resource templates: %w", err)
	}
	return &ListAllResourceTemplatesResult{ResourceTemplates: templates}, nil
}

func (c *Client) Complete(r mcp.CompleteParams) (*mcp.CompleteResult, error) {
	return call(c, "Complete", func(ctx context.Context) (*mcp.CompleteResult, error) {
		return c.session.Complete(ctx, &r)
	})
}

// SetLoggingLevel asks the server for log messages at level or above.
func (c *Client) SetLoggingLevel(r mcp.SetLoggingLevelParams) error {
	_, err := call(c, "SetLoggingLevel", func(ctx context.Context) (struct{}, error) {
		if c.session.InitializeResult().ProtocolVersion >= statelessProtocolVersion {
			// Servers ignore session log levels on these sessions.
			return struct{}{}, fmt.Errorf("logging/setLevel needs protocol before %s; set %q in each request's _meta instead", statelessProtocolVersion, mcp.MetaKeyLogLevel)
		}
		return struct{}{}, c.session.SetLoggingLevel(ctx, &r)
	})
	return err
}

func (c *Client) Subscribe(r mcp.SubscribeParams) error {
	_, err := call(c, "Subscribe", func(ctx context.Context) (struct{}, error) {
		return struct{}{}, c.session.Subscribe(ctx, &r)
	})
	return err
}

func (c *Client) Unsubscribe(r mcp.UnsubscribeParams) error {
	_, err := call(c, "Unsubscribe", func(ctx context.Context) (struct{}, error) {
		return struct{}{}, c.session.Unsubscribe(ctx, &r)
	})
	return err
}

func pushRequestMetrics(client *Client, method string, duration time.Duration, err error) {
	metrics.PushIfNotDone(client.vu.Context(), client.vu.State().Samples, metrics.Sample{
		TimeSeries: metrics.TimeSeries{
			Metric: client.metrics.RequestDuration,
			Tags: client.vu.State().Tags.GetCurrentValues().Tags.With(
				"method", method,
			),
		},
		Time:  time.Now(),
		Value: float64(duration) / float64(time.Millisecond),
	})

	metrics.PushIfNotDone(client.vu.Context(), client.vu.State().Samples, metrics.Sample{
		TimeSeries: metrics.TimeSeries{
			Metric: client.metrics.RequestCount,
			Tags: client.vu.State().Tags.GetCurrentValues().Tags.With(
				"method", method,
			),
		},
		Time:  time.Now(),
		Value: 1,
	})

	if err != nil {
		metrics.PushIfNotDone(client.vu.Context(), client.vu.State().Samples, metrics.Sample{
			TimeSeries: metrics.TimeSeries{
				Metric: client.metrics.RequestErrors,
				Tags: client.vu.State().Tags.GetCurrentValues().Tags.With(
					"method", method,
				),
			},
			Time:  time.Now(),
			Value: 1,
		})
	}
}
