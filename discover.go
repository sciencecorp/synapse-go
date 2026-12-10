package synapse

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"
)

// DiscoveryPort is the UDP port devices announce themselves on.
const DiscoveryPort = 6470

// Advertisement is one device's announcement on the local network.
type Advertisement struct {
	Host       string // address the announcement came from
	Port       int    // port of the device's control API
	Capability string
	Name       string
	Serial     string
}

// Address is the "host:port" to give NewDevice.
func (a Advertisement) Address() string {
	return net.JoinHostPort(a.Host, strconv.Itoa(a.Port))
}

// Discover listens for device announcements for the given time and returns
// the devices heard, each once. Devices announce about once a second.
func Discover(ctx context.Context, timeout time.Duration) ([]Advertisement, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var found []Advertisement
	err := DiscoverFunc(ctx, func(a Advertisement) bool {
		found = append(found, a)
		return true
	})
	return found, err
}

// DiscoverFunc listens for device announcements and calls fn for each device
// the first time it is heard, until ctx ends or fn returns false. Neither is
// an error.
func DiscoverFunc(ctx context.Context, fn func(Advertisement) bool) error {
	return discoverOn(ctx, DiscoveryPort, fn)
}

func discoverOn(ctx context.Context, port int, fn func(Advertisement) bool) error {
	// Several listeners on one machine must be able to share the port.
	config := net.ListenConfig{Control: reusePort}
	conn, err := config.ListenPacket(ctx, "udp4", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	defer conn.Close()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			conn.SetReadDeadline(time.Now()) // wake the read below
		case <-done:
		}
	}()

	seen := map[Advertisement]bool{}
	buffer := make([]byte, 1024)
	for {
		n, from, err := conn.ReadFrom(buffer)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		advertisement, ok := parseAdvertisement(string(buffer[:n]))
		if !ok {
			continue
		}
		if udp, isUDP := from.(*net.UDPAddr); isUDP {
			advertisement.Host = udp.IP.String()
		}
		if seen[advertisement] {
			continue
		}
		seen[advertisement] = true
		if !fn(advertisement) {
			return nil
		}
	}
}

// parseAdvertisement reads "ID <serial> <capability> <port> <name>".
func parseAdvertisement(message string) (Advertisement, bool) {
	fields := strings.Fields(message)
	if len(fields) != 5 || fields[0] != "ID" {
		return Advertisement{}, false
	}
	port, err := strconv.Atoi(fields[3])
	if err != nil || port < 1 || port > 65535 {
		return Advertisement{}, false
	}
	return Advertisement{Serial: fields[1], Capability: fields[2], Port: port, Name: fields[4]}, true
}
