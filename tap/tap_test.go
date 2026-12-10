package tap

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/go-zeromq/zmq4"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

func TestEndpointFor(t *testing.T) {
	got, err := endpointFor("tcp://0.0.0.0:5555", "10.0.0.5")
	if err != nil || got != "tcp://10.0.0.5:5555" {
		t.Errorf("endpointFor = %q, %v", got, err)
	}
	if got, _ := endpointFor("tcp://*:5555", "::1"); got != "tcp://[::1]:5555" {
		t.Errorf("endpointFor with IPv6 = %q", got)
	}
	for _, bad := range []string{"5555", "tcp://nohost"} {
		if _, err := endpointFor(bad, "10.0.0.5"); err == nil {
			t.Errorf("endpointFor accepted %q", bad)
		}
	}
}

func port(t *testing.T, socket zmq4.Socket) string {
	t.Helper()
	_, port, err := net.SplitHostPort(socket.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func TestProducerTap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// The device's side of a producer tap: a bound PUB socket.
	publisher := zmq4.NewPub(ctx)
	defer publisher.Close()
	if err := publisher.Listen("tcp://127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	// The endpoint names the address the device bound, not one to dial.
	tap, err := Open(&pb.TapConnection{
		Name:     "broadband_source_1",
		Endpoint: "tcp://0.0.0.0:" + port(t, publisher),
		TapType:  pb.TapType_TAP_TYPE_PRODUCER,
	}, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()

	// A subscription takes a moment to reach the publisher, and what is
	// published before then is dropped.
	go func() {
		for ctx.Err() == nil {
			publisher.Send(zmq4.NewMsg([]byte("frame")))
			time.Sleep(5 * time.Millisecond)
		}
	}()
	data, err := tap.Read(ctx)
	if err != nil || string(data) != "frame" {
		t.Fatalf("Read = %q, %v", data, err)
	}
	if err := tap.Send([]byte("x")); err == nil {
		t.Error("Send worked on a producer tap")
	}

	// Messages keep arriving, so one is always waiting: an ended context and
	// a closed tap must still win over it.
	time.Sleep(50 * time.Millisecond)
	ended, end := context.WithCancel(ctx)
	end()
	if _, err := tap.Read(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("Read with an ended context returned %v", err)
	}
	if err := tap.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := tap.Read(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("Read on a closed tap returned %v", err)
	}
}

func TestCloseWakesReader(t *testing.T) {
	publisher := zmq4.NewPub(context.Background())
	defer publisher.Close()
	if err := publisher.Listen("tcp://127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	tap, err := Open(&pb.TapConnection{Endpoint: "tcp://127.0.0.1:" + port(t, publisher)}, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := tap.Read(context.Background())
		result <- err
	}()
	time.Sleep(50 * time.Millisecond)
	tap.Close()
	select {
	case err := <-result:
		if err == nil {
			t.Error("Read returned a message from a silent tap")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Read is still waiting after Close")
	}
}

func TestReadStopsWithContext(t *testing.T) {
	publisher := zmq4.NewPub(context.Background())
	defer publisher.Close()
	if err := publisher.Listen("tcp://127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	tap, err := Open(&pb.TapConnection{Endpoint: "tcp://127.0.0.1:" + port(t, publisher)}, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := tap.Read(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Read returned %v", err)
	}
}

func TestConsumerTap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// The device's side of a consumer tap: a bound SUB socket.
	subscriber := zmq4.NewSub(ctx)
	defer subscriber.Close()
	if err := subscriber.Listen("tcp://127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.SetOption(zmq4.OptionSubscribe, ""); err != nil {
		t.Fatal(err)
	}

	tap, err := Open(&pb.TapConnection{
		Endpoint: "tcp://0.0.0.0:" + port(t, subscriber),
		TapType:  pb.TapType_TAP_TYPE_CONSUMER,
	}, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()
	if _, err := tap.Read(ctx); err == nil {
		t.Error("Read worked on a consumer tap")
	}

	received := make(chan []byte, 1)
	go func() {
		if message, err := subscriber.Recv(); err == nil {
			received <- message.Bytes()
		}
	}()
	for {
		if err := tap.Send([]byte("stim")); err != nil {
			t.Fatal(err)
		}
		select {
		case data := <-received:
			if string(data) != "stim" {
				t.Errorf("device received %q", data)
			}
			return
		case <-ctx.Done():
			t.Fatal("device received nothing")
		case <-time.After(5 * time.Millisecond):
		}
	}
}
