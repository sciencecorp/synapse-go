package synapse

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// DeployOptions adjusts Deploy.
type DeployOptions struct {
	// Progress is called after each chunk with the bytes sent and the
	// package's size.
	Progress func(sent, total uint64)

	// OnMessage is called with each message the device reports while it
	// receives and installs the package.
	OnMessage func(message string)
}

// Deploy installs an application package (a .deb file) on the device. It
// returns a *DeviceError if the device reports that the installation failed.
func (d *Device) Deploy(ctx context.Context, packagePath string, opts *DeployOptions) error {
	if opts == nil {
		opts = &DeployOptions{}
	}
	file, err := os.Open(packagePath)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	name := filepath.Base(packagePath)
	total := uint64(info.Size())

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := d.rpc.DeployApp(ctx)
	if err != nil {
		return err
	}

	// The device reports as it goes, so its replies are read while sending.
	received := make(chan error, 1)
	go func() {
		for {
			response, err := stream.Recv()
			if err == io.EOF {
				received <- nil
				return
			}
			if err != nil {
				received <- err
				return
			}
			if opts.OnMessage != nil && response.GetMessage() != "" {
				opts.OnMessage(response.GetMessage())
			}
			if response.GetStatus() != pb.StatusCode_kOk {
				received <- &DeviceError{Code: response.GetStatus(), Message: response.GetMessage()}
				// The device may stop reading without ending the call, which
				// would leave a Send waiting on flow control for good.
				cancel()
				return
			}
		}
	}()

	sendErr := func() error {
		// The first message describes the package; the rest are its bytes.
		err := stream.Send(&pb.AppPackageChunk{Data: &pb.AppPackageChunk_Metadata{Metadata: &pb.PackageMetadata{
			Name:      name,
			Version:   packageVersion(name),
			Size:      total,
			Sha256Sum: hex.EncodeToString(hash.Sum(nil)),
		}}})
		if err != nil {
			return err
		}
		var sent uint64
		buffer := make([]byte, chunkBytes)
		for {
			n, readErr := io.ReadFull(file, buffer)
			if n > 0 {
				if err := stream.Send(&pb.AppPackageChunk{Data: &pb.AppPackageChunk_FileChunk{FileChunk: buffer[:n]}}); err != nil {
					return err
				}
				sent += uint64(n)
				if opts.Progress != nil {
					opts.Progress(sent, total)
				}
			}
			if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
				return stream.CloseSend()
			}
			if readErr != nil {
				return readErr
			}
		}
	}()
	if sendErr != nil && !errors.Is(sendErr, io.EOF) {
		select {
		case err := <-received:
			if err != nil {
				return err // the device's reason for the send failing
			}
		default:
		}
		return sendErr // a local failure; returning cancels the call
	}
	// A Send that fails with io.EOF means the call already ended: the reason
	// is what the reading side saw.
	return <-received
}

// packageVersion takes the version out of "name_version_architecture.deb".
func packageVersion(fileName string) string {
	parts := strings.Split(fileName, "_")
	if len(parts) < 2 {
		return ""
	}
	return parts[1]
}
