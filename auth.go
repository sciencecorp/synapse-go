package synapse

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// TokenStore is the file that holds pairing tokens, one device per line:
//
//	# serial	name	token
//	NYX1512-0042	sci-fi-1234	f3a9c1...
//
// Tokens are keyed on the device serial; the name is only a hint for people
// reading the file. The format is shared with synapse-python, so a device
// paired with synapsectl is paired for this client too, and the other way
// round.
type TokenStore struct {
	Path string
}

// TokenEntry is one line of a TokenStore.
type TokenEntry struct {
	Serial string
	Name   string
	Token  string
}

// DefaultTokenStore is the store at $SCIFI_ENV_FILE, or ~/.scifi-env when that
// is not set.
func DefaultTokenStore() *TokenStore {
	if override := os.Getenv("SCIFI_ENV_FILE"); override != "" {
		return &TokenStore{Path: override}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		home = "."
	}
	return &TokenStore{Path: filepath.Join(home, ".scifi-env")}
}

// Load returns the stored entries by serial. A file that does not exist is an
// empty store.
func (s *TokenStore) Load() (map[string]TokenEntry, error) {
	entries := map[string]TokenEntry{}
	file, err := os.Open(s.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return entries, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		entries[fields[0]] = TokenEntry{Serial: fields[0], Name: fields[1], Token: fields[2]}
	}
	return entries, scanner.Err()
}

// Token returns the token stored for a device serial.
func (s *TokenStore) Token(serial string) (string, bool, error) {
	entries, err := s.Load()
	if err != nil {
		return "", false, err
	}
	entry, ok := entries[serial]
	return entry.Token, ok, nil
}

// storeMu makes each Save and Remove in this process one step, so two of them
// cannot both start from the same file and lose each other's change. Other
// processes (synapsectl among them) are not held off: the file has no lock.
var storeMu sync.Mutex

// Save adds or replaces the entry for a serial and leaves the others as they are.
func (s *TokenStore) Save(serial, name, token string) error {
	if strings.ContainsAny(serial, " \t\r\n") || serial == "" || strings.HasPrefix(serial, "#") {
		return fmt.Errorf("synapse: cannot store a token under serial %q", serial)
	}
	if strings.ContainsAny(token, " \t\r\n") || token == "" {
		return errors.New("synapse: cannot store an empty token or one that contains whitespace")
	}
	storeMu.Lock()
	defer storeMu.Unlock()
	entries, err := s.Load()
	if err != nil {
		return err
	}
	// Fields are split on whitespace when read back, so the name must be one word.
	name = strings.Join(strings.Fields(name), "_")
	if name == "" {
		name = "-"
	}
	entries[serial] = TokenEntry{Serial: serial, Name: name, Token: token}
	return s.write(entries)
}

// Remove drops the entry for a serial. It reports whether there was one.
func (s *TokenStore) Remove(serial string) (bool, error) {
	storeMu.Lock()
	defer storeMu.Unlock()
	entries, err := s.Load()
	if err != nil {
		return false, err
	}
	if _, ok := entries[serial]; !ok {
		return false, nil
	}
	delete(entries, serial)
	return true, s.write(entries)
}

// write replaces the file through a temporary file in the same directory, so
// a reader sees the whole old file or the whole new one and a crash cannot
// lose every device's token. The file is only ever readable by its owner.
func (s *TokenStore) write(entries map[string]TokenEntry) error {
	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	serials := make([]string, 0, len(entries))
	for serial := range entries {
		serials = append(serials, serial)
	}
	sort.Strings(serials)

	var content strings.Builder
	content.WriteString("# serial\tname\ttoken\n")
	for _, serial := range serials {
		entry := entries[serial]
		fmt.Fprintf(&content, "%s\t%s\t%s\n", entry.Serial, entry.Name, entry.Token)
	}

	tmp, err := os.CreateTemp(dir, ".scifi-env.*.tmp") // created with mode 0600
	if err != nil {
		return err
	}
	_, err = tmp.WriteString(content.String())
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), s.Path)
	}
	if err != nil {
		os.Remove(tmp.Name())
	}
	return err
}

const (
	authMetadataKey = "authorization"
	authScheme      = "Bearer "

	infoMethod        = "/synapse.SynapseDevice/Info"
	requestAuthMethod = "/synapse.SynapseDevice/RequestAuth"
)

// The calls a device answers without a token. The token is not attached to
// them, so reading a device's serial or pairing again never depends on a
// token the device may no longer accept.
func isOpenMethod(method string) bool {
	return method == infoMethod || method == requestAuthMethod
}

// authenticator attaches the pairing token to the calls that need one.
type authenticator struct {
	store *TokenStore // nil: only an explicit token is used

	mu       sync.Mutex
	token    string
	resolved bool
}

func (a *authenticator) setToken(token string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.token, a.resolved = token, true
}

// tokenFor returns the token to send, looking it up in the store the first
// time a call needs it: one Info call for the device's serial, then the entry
// for that serial. Nothing is asked of the device when the store is empty.
func (a *authenticator) tokenFor(ctx context.Context, conn *grpc.ClientConn) string {
	a.mu.Lock()
	token, resolved := a.token, a.resolved || a.store == nil
	a.mu.Unlock()
	if resolved {
		return token
	}
	// The lock is not held while the device is asked: a call with a short
	// deadline must not wait behind another call's lookup. Calls that start
	// together may each look the serial up, and they get the same answer.
	entries, err := a.store.Load()
	if err != nil || len(entries) == 0 {
		if err == nil {
			a.resolve("")
		}
		return ""
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	info := new(pb.DeviceInfo)
	if err := conn.Invoke(ctx, infoMethod, &emptypb.Empty{}, info); err != nil {
		// Not remembered: the device may only be unreachable for now.
		return ""
	}
	return a.resolve(entries[info.GetSerial()].Token)
}

// resolve records the outcome of a lookup, unless a token was set meanwhile
// (by Pair or RevokeAuth), which is newer than what the lookup read.
func (a *authenticator) resolve(token string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.resolved {
		a.token, a.resolved = token, true
	}
	return a.token
}

func (a *authenticator) attach(ctx context.Context, method string, conn *grpc.ClientConn) context.Context {
	if isOpenMethod(method) {
		return ctx
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get(authMetadataKey)) > 0 {
		return ctx // the caller supplied its own
	}
	token := a.tokenFor(ctx, conn)
	if token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, authMetadataKey, authScheme+token)
}

// ErrPairingRefused is returned by Pair when the device does not grant access:
// the person at the device denied the request, or nobody answered in time.
var ErrPairingRefused = errors.New("synapse: pairing was not granted")

// DefaultClientLabel is how this machine names itself on the device's screen
// when pairing: "user@hostname".
func DefaultClientLabel() string {
	host, hostErr := os.Hostname()
	current, userErr := user.Current()
	if hostErr != nil || userErr != nil {
		return "unidentified client"
	}
	name := current.Username
	if i := strings.LastIndexByte(name, '\\'); i >= 0 {
		name = name[i+1:] // Windows reports DOMAIN\user
	}
	return name + "@" + host
}

// RequestAuth starts the pairing handshake and returns its events: first a
// challenge with the code the device is showing, then the result once a
// person at the device has answered. Pair wraps this for the usual case.
func (d *Device) RequestAuth(ctx context.Context, label string) (grpc.ServerStreamingClient[pb.AuthEvent], error) {
	return d.rpc.RequestAuth(ctx, &pb.AuthRequest{ClientLabel: label})
}

// Pair asks the device for access. The device shows a short code, which
// onChallenge receives so the caller can show the same one, and Pair then
// waits for a person at the device to allow or deny the request; give ctx a
// deadline to bound that wait.
//
// On success the token is used for this Device's later calls, saved in the
// token store (unless the Device was created with WithTokenStore(nil)) and
// returned. If access is not granted the error wraps ErrPairingRefused.
func (d *Device) Pair(ctx context.Context, label string, onChallenge func(*pb.AuthChallenge)) (string, error) {
	// Cancelling on return withdraws a request that is still waiting.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	info, err := d.Info(ctx)
	if err != nil {
		return "", err
	}
	if info.GetSerial() == "" && d.auth.store != nil {
		return "", errors.New("synapse: the device did not report a serial number, so its token cannot be stored")
	}
	if label == "" {
		label = DefaultClientLabel()
	}

	stream, err := d.RequestAuth(ctx, label)
	if err != nil {
		return "", err
	}
	event, err := stream.Recv()
	if err != nil {
		return "", err
	}
	challenge := event.GetChallenge()
	if challenge == nil {
		return "", errors.New("synapse: the device did not send a pairing code")
	}
	if onChallenge != nil {
		onChallenge(challenge)
	}

	event, err = stream.Recv()
	if err != nil {
		return "", err
	}
	result := event.GetResult()
	if result == nil {
		return "", errors.New("synapse: the device did not send a pairing result")
	}
	if !result.GetGranted() {
		return "", fmt.Errorf("%w: %s", ErrPairingRefused, result.GetReason())
	}
	if result.GetToken() == "" {
		return "", errors.New("synapse: the device granted access without a token")
	}

	d.auth.setToken(result.GetToken())
	if d.auth.store != nil {
		if err := d.auth.store.Save(info.GetSerial(), info.GetName(), result.GetToken()); err != nil {
			return result.GetToken(), fmt.Errorf("synapse: paired, but the token could not be saved: %w", err)
		}
	}
	return result.GetToken(), nil
}

// RevokeAuth revokes the token this Device sends, on the device, and stops
// sending it. It does not touch the token store; see Unpair.
func (d *Device) RevokeAuth(ctx context.Context) error {
	if _, err := d.rpc.RevokeAuth(ctx, &pb.RevokeAuthRequest{}); err != nil {
		return err
	}
	d.auth.setToken("")
	return nil
}

// Unpair revokes this client's access on the device and forgets its token.
//
// A device that no longer accepts the token has nothing left to revoke, so
// the stored copy is removed in that case too. On any other failure the token
// is kept: without it this client could not revoke itself later.
func (d *Device) Unpair(ctx context.Context) error {
	info, err := d.Info(ctx)
	if err != nil {
		return err
	}
	if err := d.RevokeAuth(ctx); err != nil && status.Code(err) != codes.Unauthenticated {
		return err
	}
	d.auth.setToken("")
	if d.auth.store != nil {
		_, err = d.auth.store.Remove(info.GetSerial())
	}
	return err
}
