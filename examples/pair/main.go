// Asks a device for access and stores the token it grants.
//
//	go run ./examples/pair 10.0.0.5
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	synapse "github.com/sciencecorp/synapse-go"
	"github.com/sciencecorp/synapse-go/synapsepb"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: pair <host[:port]>")
	}
	device, err := synapse.NewDevice(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	defer device.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	_, err = device.Pair(ctx, "", func(challenge *synapsepb.AuthChallenge) {
		fmt.Printf("Pairing code: %s\n", challenge.GetCode())
		fmt.Printf("If the device shows the same code, tap Allow. The request expires in %d seconds.\n", challenge.GetExpiresInSec())
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Paired. Token saved to %s\n", synapse.DefaultTokenStore().Path)
}
