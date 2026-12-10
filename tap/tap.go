// Package tap reads from and writes to the data taps of a running signal
// chain.
//
// A tap is a ZeroMQ endpoint on the device that carries one kind of message,
// such as the broadband frames a source produces. Device.ListTaps says which
// taps there are and what each carries:
//
//	t, err := tap.Connect(ctx, device, "broadband_source_1")
//	if err != nil { ... }
//	defer t.Close()
//
//	for {
//		data, err := t.Read(ctx)
//		if err != nil { ... }
//		var frame synapsepb.BroadbandFrame
//		if err := proto.Unmarshal(data, &frame); err != nil { ... }
//	}
package tap

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/go-zeromq/zmq4"

	synapse "github.com/sciencecorp/synapse-go"
	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// ErrNotFound is returned by Connect when the device has no tap of that name.
var ErrNotFound = errors.New("tap: no tap with that name")

// ErrClosed is returned by Read once the tap has been closed.
var ErrClosed = errors.New("tap: closed")

// queueLength is how many received messages wait for Read before the socket
// stops being drained.
const queueLength = 1024

// Tap is a connection to one tap. Read and Send may be used from several
// goroutines.
type Tap struct {
	// Info describes the tap: its name, whether it produces or consumes, and
	// the protobuf message type it carries.
	Info *pb.TapConnection

	socket   zmq4.Socket
	cancel   context.CancelFunc
	done     <-chan struct{}
	messages chan []byte
	failed   chan struct{}
	recvErr  error
	sendMu   sync.Mutex
}

// Connect connects to the tap with the given name. The signal chain must be
// configured, and for data to flow, started.
func Connect(ctx context.Context, device *synapse.Device, name string) (*Tap, error) {
	taps, err := device.ListTaps(ctx)
	if err != nil {
		return nil, err
	}
	for _, info := range taps {
		if info.GetName() == name {
			return Open(info, device.Host())
		}
	}
	return nil, fmt.Errorf("%w: %q", ErrNotFound, name)
}

// Open connects to a tap from its ListTaps entry. host is the device's
// address: a tap advertises the endpoint it is bound to on the device, and
// only its port is meaningful from elsewhere.
func Open(info *pb.TapConnection, host string) (*Tap, error) {
	endpoint, err := endpointFor(info.GetEndpoint(), host)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &Tap{Info: info, cancel: cancel, done: ctx.Done()}
	if t.consumes() {
		// A consumer tap takes data in, so this end publishes to it.
		t.socket = zmq4.NewPub(ctx)
	} else {
		t.socket = zmq4.NewSub(ctx)
	}
	if err := t.socket.Dial(endpoint); err != nil {
		t.Close()
		return nil, fmt.Errorf("tap: could not connect to %s: %w", endpoint, err)
	}
	if !t.consumes() {
		if err := t.socket.SetOption(zmq4.OptionSubscribe, ""); err != nil {
			t.Close()
			return nil, err
		}
		t.messages = make(chan []byte, queueLength)
		t.failed = make(chan struct{})
		go t.receive()
	}
	return t, nil
}

func (t *Tap) consumes() bool {
	return t.Info.GetTapType() == pb.TapType_TAP_TYPE_CONSUMER
}

// endpointFor swaps the host of "scheme://host:port" for the device's.
func endpointFor(endpoint, host string) (string, error) {
	scheme, address, found := strings.Cut(endpoint, "://")
	if !found {
		return "", fmt.Errorf("tap: endpoint %q is not scheme://host:port", endpoint)
	}
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("tap: endpoint %q is not scheme://host:port", endpoint)
	}
	return scheme + "://" + net.JoinHostPort(host, port), nil
}

func (t *Tap) receive() {
	for {
		message, err := t.socket.Recv()
		if err != nil {
			t.recvErr = err
			close(t.failed)
			return
		}
		select {
		case t.messages <- message.Bytes():
		case <-t.done:
			return
		}
	}
}

// Read returns the next message from a producer tap, waiting until one
// arrives or ctx ends. The message is the serialized form of the type named
// by Info.MessageType.
func (t *Tap) Read(ctx context.Context) ([]byte, error) {
	if t.messages == nil {
		return nil, errors.New("tap: a consumer tap cannot be read from")
	}
	// Checked first: with a busy tap a message is always waiting, and the
	// select below would keep choosing it over an ended ctx or a closed tap.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-t.done:
		return nil, ErrClosed
	default:
	}
	select {
	case message := <-t.messages:
		return message, nil
	default:
	}
	select {
	case message := <-t.messages:
		return message, nil
	case <-t.done:
		return nil, ErrClosed
	case <-t.failed:
		return nil, t.recvErr
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Send writes one message to a consumer tap.
func (t *Tap) Send(data []byte) error {
	if !t.consumes() {
		return errors.New("tap: only a consumer tap can be sent to")
	}
	t.sendMu.Lock()
	defer t.sendMu.Unlock()
	return t.socket.Send(zmq4.NewMsg(data))
}

// Close disconnects from the tap.
func (t *Tap) Close() error {
	t.cancel()
	return t.socket.Close()
}
