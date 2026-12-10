# synapse-go

Go client library for [Synapse](https://github.com/sciencecorp/synapse-api) devices.

## Usage

```sh
go get github.com/sciencecorp/synapse-go
```

```go
import (
	synapse "github.com/sciencecorp/synapse-go"
	"github.com/sciencecorp/synapse-go/synapsepb"
)

device, err := synapse.NewDevice("10.0.0.5") // or "host:port"
if err != nil {
	return err
}
defer device.Close()

info, err := device.Info(ctx)
fmt.Println(info.GetName(), info.GetStatus().GetState())
```

`NewDevice` does not contact the device; the connection is made by the first call. Every call takes a `context.Context`, which is how to set a deadline or cancel it. `synapse.WithTimeout` sets a default limit for calls whose context has none.

The message types are generated from the Synapse API and live in `synapsepb`. Calls without a wrapper on `Device` are available on `device.RPC()`, the generated gRPC client.

## Configuring a signal chain

```go
source := synapse.NewBroadbandSource(&synapsepb.BroadbandSourceConfig{
	PeripheralId: 100,
	SampleRateHz: 30000,
	BitWidth:     12,
	Signal: &synapsepb.SignalConfig{SignalType: &synapsepb.SignalConfig_Electrode{
		Electrode: &synapsepb.ElectrodeConfig{
			Channels: []*synapsepb.Channel{{Id: 0, ElectrodeId: 0, ReferenceId: 1}},
		},
	}},
})
writer := synapse.NewDiskWriter(&synapsepb.DiskWriterConfig{Filename: "run1"})

config := &synapse.Config{}
if err := config.Add(source, writer); err != nil {
	return err
}
if err := config.Connect(source, writer); err != nil {
	return err
}

if _, err := device.Configure(ctx, config); err != nil {
	return err
}
if _, err := device.Start(ctx); err != nil {
	return err
}
```

`Configure`, `Start` and `Stop` return a `*synapse.DeviceError` when the device answers with a status other than OK. `synapse.ConfigFromProto(info.GetConfiguration())` reads back the configuration a device is running.

## Pairing

A device that requires pairing refuses most calls until the client holds a token. `Pair` asks for one: the device shows a short code, and a person there allows or denies the request.

```go
token, err := device.Pair(ctx, "", func(challenge *synapsepb.AuthChallenge) {
	fmt.Println("Check the device shows", challenge.GetCode())
})
```

The token is saved in `~/.scifi-env` (or the file named by `SCIFI_ENV_FILE`), keyed on the device's serial. That is the file `synapsectl pair` uses, so a device paired with either is paired for both. Later `Device`s find the token there on their own; `synapse.WithToken` supplies one directly, and `synapse.WithTokenStore(nil)` turns the file off.

`device.Unpair(ctx)` revokes the token on the device and forgets it.

## Finding devices

Devices announce themselves on the local network about once a second.

```go
devices, err := synapse.Discover(ctx, 3*time.Second)
for _, d := range devices {
	fmt.Println(d.Name, d.Serial, d.Address())
}
```

`DiscoverFunc` reports each device as it is heard instead.

## Files

Paths are relative to the device's data root.

```go
files, err := device.ListFiles(ctx, "", true)

size, err := device.DownloadFile(ctx, "run1/data.h5", "data.h5", &synapse.DownloadOptions{
	Stamp:    &stamp, // synapse.StampOf(file), from ListFiles
	Progress: func(done, total uint64) { fmt.Printf("\r%d / %d", done, total) },
})

written, err := device.UploadFile(ctx, "model.dlc", "models/model.dlc", nil)
err = device.DeleteFile(ctx, "run1", true)
```

A download is written to `data.h5.partial` and renamed when it completes. If it is interrupted, calling `DownloadFile` again continues where it stopped; with a `Stamp`, it starts over instead if the file on the device has changed since. `ReadFile` and `WriteFile` are the same transfers to an `io.Writer` and from an `io.Reader`.

## Taps

A running signal chain offers taps: ZeroMQ endpoints that each carry one kind of message. The `tap` package reads from them.

```go
import "github.com/sciencecorp/synapse-go/tap"

taps, err := device.ListTaps(ctx)

t, err := tap.Connect(ctx, device, "broadband_source_1")
if err != nil {
	return err
}
defer t.Close()

for {
	data, err := t.Read(ctx)
	if err != nil {
		return err
	}
	var frame synapsepb.BroadbandFrame
	if err := proto.Unmarshal(data, &frame); err != nil {
		return err
	}
}
```

`t.Info.MessageType` names the message a tap carries. A consumer tap takes data in instead: use `t.Send`.

## Other calls

- `Query`, `StreamQuery`, `GetSettings`, `UpdateSettings`
- `GetLogs`, `TailLogs`
- `ListApps`, `Deploy` (installs a `.deb` application package)
- `synapse.DecodeSynapseVersion`, `synapse.DecodeFirmwareVersion` and `synapse.APIOutdated` for the version fields of `DeviceInfo`

## Examples

```sh
go run ./examples/discover
go run ./examples/info 10.0.0.5
go run ./examples/pair 10.0.0.5
go run ./examples/tap 10.0.0.5 broadband_source_1
```

## Development

```sh
go test ./...
```

The code in `synapsepb` and `api_version.go` is generated from the `synapse-api` submodule and checked in, so that `go get` works without `protoc`. To regenerate it after updating the submodule, with `protoc` 37.0 on your `PATH` and Go 1.27 (the plugins format their output with the Go that built them, and CI checks the result against what is checked in):

```sh
git submodule update --init
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
./scripts/generate.sh
```

Requires Go 1.26 or newer.
