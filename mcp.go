package compare

import (
	"context"
	"crypto/tls"
	"encoding/json"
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

// decode converts script params to an SDK params type through their JSON
// form, so scripts use MCP wire names such as _meta. Sobek's ExportTo would
// copy every field into the embedded Meta map and send it as _meta.
func decode[P any](v sobek.Value) (*P, error) {
	p := new(P)
	if common.IsNullish(v) {
		return p, nil
	}
	b, err := json.Marshal(v.Export())
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if err := json.Unmarshal(b, p); err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	return p, nil
}

// request decodes params and runs fn as one measured MCP request.
func request[P, R any](c *Client, method string, params sobek.Value, fn func(context.Context, *P) (R, error)) (R, error) {
	p, err := decode[P](params)
	if err != nil {
		var zero R
		return zero, err
	}
	return call(c, method, func(ctx context.Context) (R, error) { return fn(ctx, p) })
}

// noResult adapts SDK calls that only return an error.
func noResult[P any](fn func(context.Context, *P) error) func(context.Context, *P) (struct{}, error) {
	return func(ctx context.Context, p *P) (struct{}, error) { return struct{}{}, fn(ctx, p) }
}

// listAll decodes params and drains a paginated SDK iterator into a non-nil slice.
func listAll[P, T any](c *Client, method string, params sobek.Value, items func(context.Context, *P) iter.Seq2[*T, error]) ([]T, error) {
	return request(c, method, params, func(ctx context.Context, p *P) ([]T, error) {
		all := []T{}
		for item, err := range items(ctx, p) {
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

func (c *Client) ListTools(params sobek.Value) (*mcp.ListToolsResult, error) {
	return request(c, "ListTools", params, c.session.ListTools)
}

type ListAllToolsResult struct {
	Tools []mcp.Tool
}

func (c *Client) ListAllTools(params sobek.Value) (*ListAllToolsResult, error) {
	tools, err := listAll(c, "ListAllTools", params, c.session.Tools)
	if err != nil {
		return nil, fmt.Errorf("failed to list tools: %w", err)
	}
	return &ListAllToolsResult{Tools: tools}, nil
}

func (c *Client) CallTool(params sobek.Value) (*mcp.CallToolResult, error) {
	return request(c, "CallTool", params, c.session.CallTool)
}

func (c *Client) ListResources(params sobek.Value) (*mcp.ListResourcesResult, error) {
	return request(c, "ListResources", params, c.session.ListResources)
}

type ListAllResourcesResult struct {
	Resources []mcp.Resource
}

func (c *Client) ListAllResources(params sobek.Value) (*ListAllResourcesResult, error) {
	resources, err := listAll(c, "ListAllResources", params, c.session.Resources)
	if err != nil {
		return nil, fmt.Errorf("failed to list resources: %w", err)
	}
	return &ListAllResourcesResult{Resources: resources}, nil
}

func (c *Client) ReadResource(params sobek.Value) (*mcp.ReadResourceResult, error) {
	return request(c, "ReadResource", params, c.session.ReadResource)
}

func (c *Client) ListResourceTemplates(params sobek.Value) (*mcp.ListResourceTemplatesResult, error) {
	return request(c, "ListResourceTemplates", params, c.session.ListResourceTemplates)
}

type ListAllResourceTemplatesResult struct {
	ResourceTemplates []mcp.ResourceTemplate
}

func (c *Client) ListAllResourceTemplates(params sobek.Value) (*ListAllResourceTemplatesResult, error) {
	templates, err := listAll(c, "ListAllResourceTemplates", params, c.session.ResourceTemplates)
	if err != nil {
		return nil, fmt.Errorf("failed to list resource templates: %w", err)
	}
	return &ListAllResourceTemplatesResult{ResourceTemplates: templates}, nil
}

func (c *Client) ListPrompts(params sobek.Value) (*mcp.ListPromptsResult, error) {
	return request(c, "ListPrompts", params, c.session.ListPrompts)
}

type ListAllPromptsResult struct {
	Prompts []mcp.Prompt
}

func (c *Client) ListAllPrompts(params sobek.Value) (*ListAllPromptsResult, error) {
	prompts, err := listAll(c, "ListAllPrompts", params, c.session.Prompts)
	if err != nil {
		return nil, fmt.Errorf("failed to list prompts: %w", err)
	}
	return &ListAllPromptsResult{Prompts: prompts}, nil
}

func (c *Client) GetPrompt(params sobek.Value) (*mcp.GetPromptResult, error) {
	return request(c, "GetPrompt", params, c.session.GetPrompt)
}

func (c *Client) Complete(params sobek.Value) (*mcp.CompleteResult, error) {
	return request(c, "Complete", params, c.session.Complete)
}

// SetLoggingLevel asks the server for log messages at level or above.
func (c *Client) SetLoggingLevel(params sobek.Value) error {
	_, err := request(c, "SetLoggingLevel", params, noResult(func(ctx context.Context, p *mcp.SetLoggingLevelParams) error {
		if c.session.InitializeResult().ProtocolVersion >= statelessProtocolVersion {
			// Servers ignore session log levels on these sessions.
			return fmt.Errorf("logging/setLevel needs protocol before %s; set %q in each request's _meta instead", statelessProtocolVersion, mcp.MetaKeyLogLevel)
		}
		return c.session.SetLoggingLevel(ctx, p)
	}))
	return err
}

func (c *Client) Subscribe(params sobek.Value) error {
	_, err := request(c, "Subscribe", params, noResult(c.session.Subscribe))
	return err
}

func (c *Client) Unsubscribe(params sobek.Value) error {
	_, err := request(c, "Unsubscribe", params, noResult(c.session.Unsubscribe))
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
