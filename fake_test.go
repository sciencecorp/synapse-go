package synapse

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// fakeDevice is an in-process SynapseDevice. It records the authorization
// header of every call and serves files from memory.
type fakeDevice struct {
	pb.UnimplementedSynapseDeviceServer

	mu          sync.Mutex
	auth        map[string][]string // full method name -> headers seen
	serial      string
	status      *pb.Status // answer to Configure, Start and Stop
	configured  *pb.DeviceConfiguration
	files       map[string][]byte
	readOffsets []uint64
	failReadAt  int // stop a ReadFile after this many bytes, once; 0 = never
	authResult  *pb.AuthResult
	deployed    []*pb.AppPackageChunk
	deployReply []*pb.AppDeployResponse
	revoked     int
	failQueries bool
	revokeErr   error
}

func (f *fakeDevice) record(ctx context.Context, method string) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth[method] = append(f.auth[method], md.Get("authorization")...)
	if len(md.Get("authorization")) == 0 {
		f.auth[method] = append(f.auth[method], "")
	}
}

func (f *fakeDevice) seen(method string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.auth["/synapse.SynapseDevice/"+method]...)
}

func (f *fakeDevice) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	f.record(ctx, info.FullMethod)
	return handler(ctx, req)
}

func (f *fakeDevice) stream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	f.record(ss.Context(), info.FullMethod)
	return handler(srv, ss)
}

func (f *fakeDevice) Info(context.Context, *emptypb.Empty) (*pb.DeviceInfo, error) {
	return &pb.DeviceInfo{Name: "sci-fi-1234", Serial: f.serial}, nil
}

func (f *fakeDevice) Configure(_ context.Context, config *pb.DeviceConfiguration) (*pb.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.configured = config
	return f.status, nil
}

func (f *fakeDevice) Start(context.Context, *emptypb.Empty) (*pb.Status, error) { return f.status, nil }
func (f *fakeDevice) Stop(context.Context, *emptypb.Empty) (*pb.Status, error)  { return f.status, nil }

func (f *fakeDevice) Query(_ context.Context, request *pb.QueryRequest) (*pb.QueryResponse, error) {
	if request.GetQueryType() == pb.QueryRequest_kListTaps && !f.failQueries {
		return &pb.QueryResponse{Response: &pb.QueryResponse_ListTapsResponse{ListTapsResponse: &pb.ListTapsResponse{
			Taps: []*pb.TapConnection{{Name: "broadband_source_1", Endpoint: "tcp://0.0.0.0:5555"}},
		}}}, nil
	}
	return &pb.QueryResponse{Status: &pb.Status{Code: pb.StatusCode_kQueryFailed, Message: "unsupported"}}, nil
}

func (f *fakeDevice) RequestAuth(_ *pb.AuthRequest, stream grpc.ServerStreamingServer[pb.AuthEvent]) error {
	challenge := &pb.AuthChallenge{Code: "4821", ExpiresInSec: 60}
	if err := stream.Send(&pb.AuthEvent{Event: &pb.AuthEvent_Challenge{Challenge: challenge}}); err != nil {
		return err
	}
	return stream.Send(&pb.AuthEvent{Event: &pb.AuthEvent_Result{Result: f.authResult}})
}

func (f *fakeDevice) RevokeAuth(context.Context, *pb.RevokeAuthRequest) (*pb.RevokeAuthResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revoked++
	if f.revokeErr != nil {
		return nil, f.revokeErr
	}
	return &pb.RevokeAuthResponse{}, nil
}

func (f *fakeDevice) ListFiles(context.Context, *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	response := &pb.ListFilesResponse{}
	for path, data := range f.files {
		response.Files = append(response.Files, &pb.ListFilesResponse_File{Path: path, SizeBytes: uint64(len(data)), Modified: 7})
	}
	return response, nil
}

func (f *fakeDevice) ReadFile(request *pb.ReadFileRequest, stream grpc.ServerStreamingServer[pb.ReadFileResponse]) error {
	f.mu.Lock()
	data, ok := f.files[request.GetPath()]
	f.readOffsets = append(f.readOffsets, request.GetStartOffsetBytes())
	failAt := f.failReadAt
	f.failReadAt = 0
	f.mu.Unlock()

	if !ok {
		return status.Error(codes.NotFound, "no such file")
	}
	offset := int(request.GetStartOffsetBytes())
	if offset > len(data) {
		return status.Error(codes.OutOfRange, "offset is past the end of the file")
	}
	const chunk = 4
	for sent := offset; sent < len(data); sent += chunk {
		if failAt > 0 && sent >= failAt {
			return status.Error(codes.Unavailable, "link dropped")
		}
		end := min(sent+chunk, len(data))
		err := stream.Send(&pb.ReadFileResponse{Data: data[sent:end], StartOffsetBytes: uint64(sent), FileSizeBytes: uint64(len(data))})
		if err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeDevice) WriteFile(stream grpc.ClientStreamingServer[pb.WriteFileRequest, pb.WriteFileResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.GetPath() == "" || len(first.GetData()) > 0 {
		return status.Error(codes.InvalidArgument, "the first message must carry only the path")
	}
	var data []byte
	for {
		message, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if message.GetPath() != "" {
			return status.Error(codes.InvalidArgument, "path repeated")
		}
		data = append(data, message.GetData()...)
	}
	f.mu.Lock()
	f.files[first.GetPath()] = data
	f.mu.Unlock()
	return stream.SendAndClose(&pb.WriteFileResponse{Path: first.GetPath(), BytesWritten: uint64(len(data))})
}

func (f *fakeDevice) DeleteFile(_ context.Context, request *pb.DeleteFileRequest) (*pb.DeleteFileResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.files[request.GetPath()]; !ok {
		return &pb.DeleteFileResponse{Path: request.GetPath(), StatusCode: pb.StatusCode_kUndefinedError}, nil
	}
	delete(f.files, request.GetPath())
	return &pb.DeleteFileResponse{Path: request.GetPath()}, nil
}

func (f *fakeDevice) DeployApp(stream grpc.BidiStreamingServer[pb.AppPackageChunk, pb.AppDeployResponse]) error {
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		f.mu.Lock()
		f.deployed = append(f.deployed, chunk)
		f.mu.Unlock()
	}
	for _, reply := range f.deployReply {
		if err := stream.Send(reply); err != nil {
			return err
		}
	}
	return nil
}

// newFake starts a fake device and returns it with a client that uses a
// token store in a temporary directory.
func newFake(t *testing.T, opts ...Option) (*fakeDevice, *Device, *TokenStore) {
	t.Helper()
	fake := &fakeDevice{
		auth:   map[string][]string{},
		serial: "NYX1512-0042",
		status: &pb.Status{},
		files:  map[string][]byte{},
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.UnaryInterceptor(fake.unary), grpc.StreamInterceptor(fake.stream))
	pb.RegisterSynapseDeviceServer(server, fake)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	store := &TokenStore{Path: filepath.Join(t.TempDir(), "scifi-env")}
	device, err := NewDevice(listener.Addr().String(), append([]Option{WithTokenStore(store)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { device.Close() })
	return fake, device, store
}
