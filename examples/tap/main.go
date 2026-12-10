// Lists a device's taps, or prints the broadband frames arriving on one.
//
//	go run ./examples/tap 10.0.0.5
//	go run ./examples/tap 10.0.0.5 broadband_source_1
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"google.golang.org/protobuf/proto"

	synapse "github.com/sciencecorp/synapse-go"
	"github.com/sciencecorp/synapse-go/synapsepb"
	"github.com/sciencecorp/synapse-go/tap"
)

func main() {
	if len(os.Args) < 2 || len(os.Args) > 3 {
		log.Fatal("usage: tap <host[:port]> [tap name]")
	}
	device, err := synapse.NewDevice(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	defer device.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if len(os.Args) == 2 {
		taps, err := device.ListTaps(ctx)
		if err != nil {
			log.Fatal(err)
		}
		for _, t := range taps {
			fmt.Printf("%-30s %-28s %s\n", t.GetName(), t.GetMessageType(), t.GetTapType())
		}
		return
	}

	t, err := tap.Connect(ctx, device, os.Args[2])
	if err != nil {
		log.Fatal(err)
	}
	defer t.Close()
	if t.Info.GetMessageType() != "synapse.BroadbandFrame" {
		log.Fatalf("this example reads synapse.BroadbandFrame; %s carries %s", t.Info.GetName(), t.Info.GetMessageType())
	}

	for {
		data, err := t.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Fatal(err)
		}
		var frame synapsepb.BroadbandFrame
		if err := proto.Unmarshal(data, &frame); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("frame %d: %d channels at %d Hz\n", frame.GetSequenceNumber(), len(frame.GetFrameData()), frame.GetSampleRateHz())
	}
}
