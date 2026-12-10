package synapse

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// DefaultPort is the TCP port of a device's control API.
const DefaultPort = 647

// Device is a connection to a Synapse device's control API. It is safe for
// concurrent use.
type Device struct {
	uri     string
	conn    *grpc.ClientConn
	rpc     pb.SynapseDeviceClient
	auth    *authenticator
	timeout time.Duration
}

type options struct {
	token    string
	store    *TokenStore
	timeout  time.Duration
	dialOpts []grpc.DialOption
}

// Option configures NewDevice.
type Option func(*options)

// WithToken sets the pairing token to send, instead of looking one up in the
// token store.
func WithToken(token string) Option {
	return func(o *options) { o.token = token }
}

// WithTokenStore sets where pairing tokens are looked up and saved. The
// default is DefaultTokenStore. Pass nil to use no store at all.
func WithTokenStore(store *TokenStore) Option {
	return func(o *options) { o.store = store }
}

// WithTimeout limits each unary call whose context has no deadline of its
// own. Streaming calls are not limited. The default is no limit.
func WithTimeout(timeout time.Duration) Option {
	return func(o *options) { o.timeout = timeout }
}

// WithDialOptions adds gRPC dial options.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dialOpts = append(o.dialOpts, opts...) }
}

// NewDevice returns a client for the device at address, which is "host" or
// "host:port". It does not contact the device: the connection is made when
// the first call needs it.
//
// A device that requires pairing refuses most calls without a token. The
// token is taken from WithToken, or else looked up in the token store by the
// device's serial the first time a call needs one.
func NewDevice(address string, opts ...Option) (*Device, error) {
	if address == "" {
		return nil, errors.New("synapse: device address is empty")
	}
	o := options{store: DefaultTokenStore()}
	for _, opt := range opts {
		opt(&o)
	}

	d := &Device{
		uri:     normalizeAddress(address),
		auth:    &authenticator{store: o.store},
		timeout: o.timeout,
	}
	if o.token != "" {
		d.auth.setToken(o.token)
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(d.interceptUnary),
		grpc.WithChainStreamInterceptor(d.interceptStream),
	}
	conn, err := grpc.NewClient(d.uri, append(dialOpts, o.dialOpts...)...)
	if err != nil {
		return nil, err
	}
	d.conn = conn
	d.rpc = pb.NewSynapseDeviceClient(conn)
	return d, nil
}

// normalizeAddress adds the default port to an address that has none.
func normalizeAddress(address string) string {
	if _, _, err := net.SplitHostPort(address); err == nil {
		return address
	}
	// No port: a host name, an IPv4 address or a bare IPv6 address.
	if len(address) > 1 && address[0] == '[' && address[len(address)-1] == ']' {
		address = address[1 : len(address)-1]
	}
	return net.JoinHostPort(address, strconv.Itoa(DefaultPort))
}

func (d *Device) interceptUnary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if _, hasDeadline := ctx.Deadline(); d.timeout > 0 && !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.timeout)
		defer cancel()
	}
	return invoker(d.auth.attach(ctx, method, cc), method, req, reply, cc, opts...)
}

func (d *Device) interceptStream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return streamer(d.auth.attach(ctx, method, cc), desc, cc, method, opts...)
}

// URI is the device's address as "host:port".
func (d *Device) URI() string { return d.uri }

// Host is the host part of the device's address.
func (d *Device) Host() string {
	host, _, err := net.SplitHostPort(d.uri)
	if err != nil {
		return d.uri
	}
	return host
}

// RPC is the generated gRPC client, for calls this type has no wrapper for.
// Calls made through it carry the pairing token like any other.
func (d *Device) RPC() pb.SynapseDeviceClient { return d.rpc }

// Close closes the connection. The Device cannot be used afterwards.
func (d *Device) Close() error { return d.conn.Close() }

// Info returns the device's name, serial, status, peripherals and current
// configuration.
func (d *Device) Info(ctx context.Context) (*pb.DeviceInfo, error) {
	return d.rpc.Info(ctx, &emptypb.Empty{})
}

// Configure applies a signal chain. It returns a *DeviceError if the device
// rejects it.
func (d *Device) Configure(ctx context.Context, config *Config) (*pb.Status, error) {
	return d.ConfigureProto(ctx, config.Proto())
}

// ConfigureProto is Configure for a configuration that is already a message.
func (d *Device) ConfigureProto(ctx context.Context, config *pb.DeviceConfiguration) (*pb.Status, error) {
	status, err := d.rpc.Configure(ctx, config)
	if err != nil {
		return nil, err
	}
	return checkStatus(status)
}

// Start starts the configured signal chain.
func (d *Device) Start(ctx context.Context) (*pb.Status, error) {
	status, err := d.rpc.Start(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, err
	}
	return checkStatus(status)
}

// Stop stops the running signal chain.
func (d *Device) Stop(ctx context.Context) (*pb.Status, error) {
	status, err := d.rpc.Stop(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, err
	}
	return checkStatus(status)
}

// Query runs a one-off query. The response carries the device's own status,
// which is returned as it is.
func (d *Device) Query(ctx context.Context, request *pb.QueryRequest) (*pb.QueryResponse, error) {
	return d.rpc.Query(ctx, request)
}

// checkedQuery is Query for the wrappers below: a status other than kOk is an
// error.
func (d *Device) checkedQuery(ctx context.Context, request *pb.QueryRequest) (*pb.QueryResponse, error) {
	response, err := d.rpc.Query(ctx, request)
	if err != nil {
		return nil, err
	}
	if _, err := checkStatus(response.GetStatus()); err != nil {
		return nil, err
	}
	return response, nil
}

// StreamQuery runs a query that reports as it goes, such as an impedance
// measurement. Each response carries its own status code.
func (d *Device) StreamQuery(ctx context.Context, request *pb.QueryRequest) (grpc.ServerStreamingClient[pb.StreamQueryResponse], error) {
	return d.rpc.StreamQuery(ctx, &pb.StreamQueryRequest{Request: request})
}

// ListTaps returns the data taps the running signal chain offers. See the
// tap package for reading from one.
func (d *Device) ListTaps(ctx context.Context) ([]*pb.TapConnection, error) {
	response, err := d.checkedQuery(ctx, &pb.QueryRequest{
		QueryType: pb.QueryRequest_kListTaps,
		Query:     &pb.QueryRequest_ListTapsQuery{ListTapsQuery: &pb.ListTapsQuery{}},
	})
	if err != nil {
		return nil, err
	}
	return response.GetListTapsResponse().GetTaps(), nil
}

// GetSettings returns the device's settings and the schema of the keys it
// accepts.
func (d *Device) GetSettings(ctx context.Context) (*pb.GetSettingsResponse, error) {
	response, err := d.checkedQuery(ctx, &pb.QueryRequest{
		QueryType: pb.QueryRequest_kGetSettings,
		Query:     &pb.QueryRequest_GetSettingsQuery{GetSettingsQuery: &pb.GetSettingsQuery{}},
	})
	if err != nil {
		return nil, err
	}
	return response.GetGetSettingsResponse(), nil
}

// UpdateSettings changes the settings present in settings.Values and leaves
// the rest as they are.
func (d *Device) UpdateSettings(ctx context.Context, settings *pb.DeviceSettings) (*pb.UpdateDeviceSettingsResponse, error) {
	response, err := d.rpc.UpdateDeviceSettings(ctx, &pb.UpdateDeviceSettingsRequest{Settings: settings})
	if err != nil {
		return nil, err
	}
	if _, err := checkStatus(response.GetStatus()); err != nil {
		return response, err
	}
	return response, nil
}

// GetLogs returns stored log entries.
func (d *Device) GetLogs(ctx context.Context, request *pb.LogQueryRequest) ([]*pb.LogEntry, error) {
	response, err := d.rpc.GetLogs(ctx, request)
	if err != nil {
		return nil, err
	}
	return response.GetEntries(), nil
}

// TailLogs streams log entries as the device writes them, until ctx ends.
func (d *Device) TailLogs(ctx context.Context, minLevel pb.LogLevel) (grpc.ServerStreamingClient[pb.LogEntry], error) {
	return d.rpc.TailLogs(ctx, &pb.TailLogsRequest{MinLevel: minLevel})
}

// ListApps returns the applications installed on the device.
func (d *Device) ListApps(ctx context.Context) ([]*pb.AppInfo, error) {
	response, err := d.rpc.ListApps(ctx, &pb.ListAppsRequest{})
	if err != nil {
		return nil, err
	}
	return response.GetApps(), nil
}
