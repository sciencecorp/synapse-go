package synapse

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

func TestNormalizeAddress(t *testing.T) {
	for address, want := range map[string]string{
		"10.0.0.5":      "10.0.0.5:647",
		"10.0.0.5:5000": "10.0.0.5:5000",
		"scifi.local":   "scifi.local:647",
		"::1":           "[::1]:647",
		"[::1]":         "[::1]:647",
		"[::1]:5000":    "[::1]:5000",
	} {
		if got := normalizeAddress(address); got != want {
			t.Errorf("normalizeAddress(%q) = %q, want %q", address, got, want)
		}
	}
	if _, err := NewDevice(""); err == nil {
		t.Error("NewDevice accepted an empty address")
	}
}

func TestNewDeviceDoesNotConnect(t *testing.T) {
	device, err := NewDevice("192.0.2.1", WithTokenStore(nil)) // TEST-NET, unreachable
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	if device.URI() != "192.0.2.1:647" || device.Host() != "192.0.2.1" {
		t.Errorf("URI %q, Host %q", device.URI(), device.Host())
	}
}

func TestExplicitTokenIsSentOnGatedCallsOnly(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t, WithToken("f3a9c1"))
	fake.authResult = &pb.AuthResult{Granted: false, Reason: "denied"}

	if _, err := device.Info(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := device.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := device.ListFiles(ctx, "", false); err != nil { // unary
		t.Fatal(err)
	}
	if _, err := device.WriteFile(ctx, "a.bin", strings.NewReader("abc"), nil); err != nil { // client stream
		t.Fatal(err)
	}
	if _, err := device.ReadFile(ctx, "a.bin", 0, &bytes.Buffer{}, nil); err != nil { // server stream
		t.Fatal(err)
	}
	stream, err := device.RequestAuth(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}

	for _, method := range []string{"Start", "ListFiles", "WriteFile", "ReadFile"} {
		if got := fake.seen(method); !reflect.DeepEqual(got, []string{"Bearer f3a9c1"}) {
			t.Errorf("%s carried %q, want the token", method, got)
		}
	}
	for _, method := range []string{"Info", "RequestAuth"} {
		if got := fake.seen(method); !reflect.DeepEqual(got, []string{""}) {
			t.Errorf("%s carried %q, want no token", method, got)
		}
	}
}

func TestTokenIsLookedUpBySerial(t *testing.T) {
	ctx := context.Background()
	fake, device, store := newFake(t)
	if err := store.Save("OTHER-0001", "other", "wrong"); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(fake.serial, "sci-fi-1234", "stored-token"); err != nil {
		t.Fatal(err)
	}

	for range 3 {
		if _, err := device.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := fake.seen("Start"); !reflect.DeepEqual(got, []string{"Bearer stored-token", "Bearer stored-token", "Bearer stored-token"}) {
		t.Errorf("Start carried %q", got)
	}
	if got := fake.seen("Info"); len(got) != 1 {
		t.Errorf("serial was resolved %d times, want once", len(got))
	}
}

func TestEmptyStoreCostsNoInfoCall(t *testing.T) {
	fake, device, _ := newFake(t)
	if _, err := device.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fake.seen("Info"); len(got) != 0 {
		t.Errorf("Info was called %d times with nothing paired", len(got))
	}
	if got := fake.seen("Start"); !reflect.DeepEqual(got, []string{""}) {
		t.Errorf("Start carried %q, want no token", got)
	}
}

func TestCallerSuppliedAuthorizationIsKept(t *testing.T) {
	fake, device, _ := newFake(t, WithToken("ours"))
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer theirs")
	if _, err := device.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := fake.seen("Start"); !reflect.DeepEqual(got, []string{"Bearer theirs"}) {
		t.Errorf("Start carried %q", got)
	}
}

func TestDeviceStatusBecomesError(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t)
	fake.status = &pb.Status{Code: pb.StatusCode_kInvalidConfiguration, Message: "no such peripheral"}

	config := &Config{}
	if err := config.Add(NewBroadbandSource(&pb.BroadbandSourceConfig{PeripheralId: 9})); err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func() (*pb.Status, error){
		"Configure": func() (*pb.Status, error) { return device.Configure(ctx, config) },
		"Start":     func() (*pb.Status, error) { return device.Start(ctx) },
		"Stop":      func() (*pb.Status, error) { return device.Stop(ctx) },
	} {
		_, err := call()
		var deviceErr *DeviceError
		if !errors.As(err, &deviceErr) || deviceErr.Code != pb.StatusCode_kInvalidConfiguration || deviceErr.Message != "no such peripheral" {
			t.Errorf("%s returned %v", name, err)
		}
	}
	if !proto.Equal(fake.configured, config.Proto()) {
		t.Errorf("device received %v", fake.configured)
	}

	response, err := device.Query(ctx, &pb.QueryRequest{QueryType: pb.QueryRequest_kImpedance})
	if err != nil || response.GetStatus().GetCode() != pb.StatusCode_kQueryFailed {
		t.Errorf("Query = %v, %v, want the device's status as it is", response, err)
	}
	fake.failQueries = true
	if _, err := device.ListTaps(ctx); !errors.As(err, new(*DeviceError)) {
		t.Errorf("ListTaps with a failed status returned %v", err)
	}
	fake.failQueries = false
	taps, err := device.ListTaps(ctx)
	if err != nil || len(taps) != 1 || taps[0].GetName() != "broadband_source_1" {
		t.Errorf("ListTaps = %v, %v", taps, err)
	}
}

func TestTimeoutAppliesToUnaryCalls(t *testing.T) {
	// Nothing listens here, so the call can only end by its deadline.
	device, err := NewDevice("192.0.2.1", WithTokenStore(nil), WithTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	started := time.Now()
	_, err = device.Info(context.Background())
	if code := status.Code(err); code != codes.DeadlineExceeded && code != codes.Unavailable {
		t.Errorf("Info returned %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("Info took %v", elapsed)
	}
}

func TestPairSavesAndUsesToken(t *testing.T) {
	ctx := context.Background()
	fake, device, store := newFake(t)
	fake.authResult = &pb.AuthResult{Granted: true, Token: "new-token"}

	var code string
	token, err := device.Pair(ctx, "me@laptop", func(c *pb.AuthChallenge) { code = c.GetCode() })
	if err != nil {
		t.Fatal(err)
	}
	if token != "new-token" || code != "4821" {
		t.Errorf("token %q, code %q", token, code)
	}
	if stored, ok, _ := store.Token(fake.serial); !ok || stored != "new-token" {
		t.Errorf("stored token %q, %v", stored, ok)
	}
	if _, err := device.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := fake.seen("Start"); !reflect.DeepEqual(got, []string{"Bearer new-token"}) {
		t.Errorf("Start after pairing carried %q", got)
	}

	if err := device.Unpair(ctx); err != nil {
		t.Fatal(err)
	}
	if got := fake.seen("RevokeAuth"); !reflect.DeepEqual(got, []string{"Bearer new-token"}) {
		t.Errorf("RevokeAuth carried %q", got)
	}
	if _, ok, _ := store.Token(fake.serial); ok {
		t.Error("token is still stored after Unpair")
	}
	if _, err := device.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := fake.seen("Start"); got[len(got)-1] != "" {
		t.Errorf("Start after Unpair carried %q", got[len(got)-1])
	}
}

func TestUnpairWhenRevokingFails(t *testing.T) {
	ctx := context.Background()
	fake, device, store := newFake(t)
	if err := store.Save(fake.serial, "sci-fi-1234", "stored"); err != nil {
		t.Fatal(err)
	}

	// Any other failure keeps the token: it is still needed to revoke later.
	fake.revokeErr = status.Error(codes.Unavailable, "busy")
	if err := device.Unpair(ctx); status.Code(err) != codes.Unavailable {
		t.Fatalf("Unpair returned %v", err)
	}
	if _, ok, _ := store.Token(fake.serial); !ok {
		t.Fatal("the token was forgotten although it was not revoked")
	}

	// A token the device no longer accepts has nothing left to revoke.
	fake.revokeErr = status.Error(codes.Unauthenticated, "unknown token")
	if err := device.Unpair(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := store.Token(fake.serial); ok {
		t.Error("the token is still stored")
	}
}

func TestPairRefused(t *testing.T) {
	fake, device, store := newFake(t)
	fake.authResult = &pb.AuthResult{Granted: false, Reason: "denied"}

	_, err := device.Pair(context.Background(), "", nil)
	if !errors.Is(err, ErrPairingRefused) || !strings.Contains(err.Error(), "denied") {
		t.Errorf("Pair returned %v", err)
	}
	if entries, _ := store.Load(); len(entries) != 0 {
		t.Errorf("a refused pairing stored %v", entries)
	}
}

func TestTokenStore(t *testing.T) {
	store := &TokenStore{Path: filepath.Join(t.TempDir(), "nested", "scifi-env")}
	if entries, err := store.Load(); err != nil || len(entries) != 0 {
		t.Fatalf("missing file: %v, %v", entries, err)
	}
	if err := store.Save("B-2", "second device", "tok2"); err != nil {
		t.Fatal(err)
	}
	if err := store.Save("A-1", "", "tok1"); err != nil {
		t.Fatal(err)
	}
	if err := store.Save("B-2", "renamed", "tok3"); err != nil {
		t.Fatal(err)
	}

	content, err := os.ReadFile(store.Path)
	if err != nil {
		t.Fatal(err)
	}
	// The layout synapse-python reads and writes.
	if want := "# serial\tname\ttoken\nA-1\t-\ttok1\nB-2\trenamed\ttok3\n"; string(content) != want {
		t.Errorf("file is %q, want %q", content, want)
	}
	if runtime.GOOS != "windows" {
		info, _ := os.Stat(store.Path)
		if info.Mode().Perm() != 0o600 {
			t.Errorf("file mode is %v, want 0600", info.Mode().Perm())
		}
	}
	if leftovers, _ := filepath.Glob(filepath.Join(filepath.Dir(store.Path), "*.tmp")); len(leftovers) != 0 {
		t.Errorf("temporary files left behind: %v", leftovers)
	}

	if removed, err := store.Remove("A-1"); err != nil || !removed {
		t.Errorf("Remove = %v, %v", removed, err)
	}
	if removed, err := store.Remove("A-1"); err != nil || removed {
		t.Errorf("second Remove = %v, %v", removed, err)
	}
	if token, ok, _ := store.Token("B-2"); !ok || token != "tok3" {
		t.Errorf("Token = %q, %v", token, ok)
	}
	if err := store.Save("bad serial", "n", "t"); err == nil {
		t.Error("Save accepted a serial with a space")
	}

	// Written by hand or by another client: spaces, comments, short lines.
	os.WriteFile(store.Path, []byte("# comment\n\nS-1   name   tok\nbroken line\n"), 0o600)
	entries, err := store.Load()
	if err != nil || len(entries) != 1 || entries["S-1"].Token != "tok" {
		t.Errorf("Load = %v, %v", entries, err)
	}
}

func TestDefaultTokenStorePath(t *testing.T) {
	t.Setenv("SCIFI_ENV_FILE", "/tmp/custom-env")
	if got := DefaultTokenStore().Path; got != "/tmp/custom-env" {
		t.Errorf("path is %q", got)
	}
	t.Setenv("SCIFI_ENV_FILE", "")
	home, _ := os.UserHomeDir()
	if got := DefaultTokenStore().Path; got != filepath.Join(home, ".scifi-env") {
		t.Errorf("path is %q", got)
	}
}

func TestConfig(t *testing.T) {
	source := NewBroadbandSource(&pb.BroadbandSourceConfig{PeripheralId: 100, SampleRateHz: 30000})
	detector := NewSpikeDetector(&pb.SpikeDetectorConfig{
		Config: &pb.SpikeDetectorConfig_Thresholder{Thresholder: &pb.Thresholder{ThresholdUV: -50}},
	})
	writer := NewDiskWriter(&pb.DiskWriterConfig{Filename: "run1"})
	stray := NewSpikeBinner(&pb.SpikeBinnerConfig{BinSizeMs: 20})

	config := &Config{}
	if err := config.Connect(source, detector); err == nil {
		t.Error("Connect accepted nodes that are not in the configuration")
	}
	if err := config.Add(source, detector); err != nil {
		t.Fatal(err)
	}
	if err := config.AddWithID(writer, 2); err == nil {
		t.Error("AddWithID accepted a duplicate id")
	}
	if err := config.AddWithID(writer, 10); err != nil {
		t.Fatal(err)
	}
	if err := config.Add(source); err == nil {
		t.Error("Add accepted a node twice")
	}
	if err := config.Add(stray); err != nil {
		t.Fatal(err)
	}
	if source.ID() != 1 || detector.ID() != 2 || writer.ID() != 10 || stray.ID() != 11 {
		t.Errorf("ids are %d %d %d %d", source.ID(), detector.ID(), writer.ID(), stray.ID())
	}
	if err := config.Connect(source, detector); err != nil {
		t.Fatal(err)
	}
	if err := config.Connect(detector, writer); err != nil {
		t.Fatal(err)
	}

	message := config.Proto()
	if len(message.Nodes) != 4 || len(message.Connections) != 2 {
		t.Fatalf("message is %v", message)
	}
	if message.Nodes[1].GetType() != pb.NodeType_kSpikeDetector || message.Nodes[1].GetSpikeDetector().GetThresholder().GetThresholdUV() != -50 {
		t.Errorf("detector is %v", message.Nodes[1])
	}
	if c := message.Connections[1]; c.SrcNodeId != 2 || c.DstNodeId != 10 {
		t.Errorf("connection is %v", c)
	}

	back, err := ConfigFromProto(message)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(back.Proto(), message) {
		t.Errorf("round trip changed the configuration: %v", back.Proto())
	}

	// A node type this package has no constructor for still round-trips, and
	// nodes without ids are numbered in place.
	loose := &pb.DeviceConfiguration{Nodes: []*pb.NodeConfig{
		{Type: pb.NodeType(99)},
		{Type: pb.NodeType_kCamera, Id: 5},
		{Type: pb.NodeType_kSpikeBinner},
	}}
	numbered, err := ConfigFromProto(loose)
	if err != nil {
		t.Fatal(err)
	}
	var ids []uint32
	for _, node := range numbered.Nodes() {
		ids = append(ids, node.ID())
	}
	if !reflect.DeepEqual(ids, []uint32{6, 5, 7}) || numbered.Nodes()[0].Type() != pb.NodeType(99) {
		t.Errorf("ids are %v", ids)
	}
	if loose.Nodes[0].Id != 0 {
		t.Error("ConfigFromProto changed its argument")
	}

	dangling := &pb.DeviceConfiguration{Connections: []*pb.NodeConnection{{SrcNodeId: 1, DstNodeId: 2}}}
	if _, err := ConfigFromProto(dangling); err == nil {
		t.Error("ConfigFromProto accepted a connection to a missing node")
	}
}

func TestVersions(t *testing.T) {
	if got := DecodeSynapseVersion(2<<24 | 6<<16 | 1); got != "2.6.1" {
		t.Errorf("DecodeSynapseVersion = %q", got)
	}
	if got, err := EncodeSynapseVersion("2.6.1"); err != nil || got != 2<<24|6<<16|1 {
		t.Errorf("EncodeSynapseVersion = %d, %v", got, err)
	}
	for _, bad := range []string{"2.6", "2.6.x", "256.0.0", "1.2.70000", ""} {
		if _, err := EncodeSynapseVersion(bad); err == nil {
			t.Errorf("EncodeSynapseVersion accepted %q", bad)
		}
	}
	if got := DecodeFirmwareVersion(2<<24 | 2<<16 | 5<<8 | 0); got != "2.5.0" {
		t.Errorf("DecodeFirmwareVersion = %q", got)
	}
	if got := DecodeFirmwareVersion(0xdeadbeef); got != "deadbeef" {
		t.Errorf("DecodeFirmwareVersion of a hash = %q", got)
	}

	current, err := EncodeSynapseVersion(APIVersion)
	if err != nil {
		t.Fatalf("APIVersion %q does not parse: %v", APIVersion, err)
	}
	if APIOutdated(0) || APIOutdated(current) || APIOutdated(current+1) || !APIOutdated(current-1) {
		t.Error("APIOutdated is wrong around the current version")
	}
}
