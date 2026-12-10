package synapse

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"
)

func TestParseAdvertisement(t *testing.T) {
	got, ok := parseAdvertisement("ID NYX1512-0042 SYN2.6.1 647 sci-fi-1234")
	want := Advertisement{Serial: "NYX1512-0042", Capability: "SYN2.6.1", Port: 647, Name: "sci-fi-1234"}
	if !ok || got != want {
		t.Errorf("parsed %+v, %v", got, ok)
	}
	for _, bad := range []string{"", "HELLO a b 647 c", "ID a b 647", "ID a b port c", "ID a b 0 c", "ID a b 647 c d"} {
		if _, ok := parseAdvertisement(bad); ok {
			t.Errorf("accepted %q", bad)
		}
	}
}

// freePort returns a UDP port nothing is bound to.
func freePort(t *testing.T) int {
	t.Helper()
	probe, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	return probe.LocalAddr().(*net.UDPAddr).Port
}

func TestDiscover(t *testing.T) {
	// Announce to a free port the way a device does.
	port := freePort(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		sender, err := net.Dial("udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			return
		}
		defer sender.Close()
		for ctx.Err() == nil {
			sender.Write([]byte("not an announcement"))
			sender.Write([]byte("ID SER-1 SYN2.6.1 647 first"))
			sender.Write([]byte("ID SER-1 SYN2.6.1 647 first"))
			sender.Write([]byte("ID SER-2 SYN2.6.1 5000 second"))
			time.Sleep(10 * time.Millisecond)
		}
	}()

	var found []Advertisement
	err := discoverOn(ctx, port, func(a Advertisement) bool {
		found = append(found, a)
		return len(found) < 2
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 2 || found[0].Serial != "SER-1" || found[1].Serial != "SER-2" {
		t.Fatalf("found %+v", found)
	}
	if found[1].Address() != "127.0.0.1:5000" || found[1].Name != "second" {
		t.Errorf("second is %+v", found[1])
	}

	// With nothing to hear, the context ending is not an error.
	quiet, cancelQuiet := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelQuiet()
	if err := discoverOn(quiet, freePort(t), func(Advertisement) bool { return true }); err != nil {
		t.Errorf("quiet discovery returned %v", err)
	}

	// Two listeners can share the port.
	first, err := (&net.ListenConfig{Control: reusePort}).ListenPacket(ctx, "udp4", ":"+strconv.Itoa(port))
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	shared, cancelShared := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelShared()
	if err := discoverOn(shared, port, func(Advertisement) bool { return true }); err != nil {
		t.Errorf("second listener on the port failed: %v", err)
	}
}
