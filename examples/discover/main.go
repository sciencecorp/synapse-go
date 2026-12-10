// Lists the devices announcing themselves on the local network.
//
//	go run ./examples/discover
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	synapse "github.com/sciencecorp/synapse-go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := synapse.DiscoverFunc(ctx, func(device synapse.Advertisement) bool {
		fmt.Printf("%-20s %-16s %s\n", device.Name, device.Serial, device.Address())
		return true
	})
	if err != nil {
		log.Fatal(err)
	}
}
