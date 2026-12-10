// Package synapse is a Go client for Synapse devices.
//
// A Device is a connection to one device's control API:
//
//	device, err := synapse.NewDevice("10.0.0.5")
//	if err != nil { ... }
//	defer device.Close()
//
//	info, err := device.Info(ctx)
//
// The message types are generated from the Synapse API protocol buffers and
// live in the synapsepb package. Calls this package has no wrapper for are
// available on Device.RPC, the generated gRPC client.
package synapse
