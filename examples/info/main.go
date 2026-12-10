// Prints a device's name, serial, versions and state.
//
//	go run ./examples/info 10.0.0.5
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	synapse "github.com/sciencecorp/synapse-go"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: info <host[:port]>")
	}
	device, err := synapse.NewDevice(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	defer device.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := device.Info(ctx)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("name:        %s\n", info.GetName())
	fmt.Printf("serial:      %s\n", info.GetSerial())
	fmt.Printf("synapse api: %s\n", synapse.DecodeSynapseVersion(info.GetSynapseVersion()))
	fmt.Printf("firmware:    %s\n", synapse.DecodeFirmwareVersion(info.GetFirmwareVersion()))
	fmt.Printf("state:       %s\n", info.GetStatus().GetState())
	for _, peripheral := range info.GetPeripherals() {
		fmt.Printf("peripheral:  %d %s (%s)\n", peripheral.GetPeripheralId(), peripheral.GetName(), peripheral.GetType())
	}
	if synapse.APIOutdated(info.GetSynapseVersion()) {
		fmt.Printf("note: the device runs an older Synapse API than this client's %s\n", synapse.APIVersion)
	}
}
