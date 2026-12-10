package synapse

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestUploadListDelete(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t)

	// Larger than one chunk, and not a multiple of it.
	content := bytes.Repeat([]byte("synapse!"), chunkBytes/8*2+3)
	local := filepath.Join(t.TempDir(), "upload.bin")
	os.WriteFile(local, content, 0o644)

	var progress []uint64
	written, err := device.UploadFile(ctx, local, "data/upload.bin", func(sent, total uint64) {
		if total != uint64(len(content)) {
			t.Errorf("total is %d", total)
		}
		progress = append(progress, sent)
	})
	if err != nil {
		t.Fatal(err)
	}
	if written != uint64(len(content)) || !bytes.Equal(fake.files["data/upload.bin"], content) {
		t.Errorf("device has %d bytes, reported %d", len(fake.files["data/upload.bin"]), written)
	}
	if want := []uint64{chunkBytes, 2 * chunkBytes, uint64(len(content))}; !reflect.DeepEqual(progress, want) {
		t.Errorf("progress was %v, want %v", progress, want)
	}

	if written, err := device.WriteFile(ctx, "empty", bytes.NewReader(nil), nil); err != nil || written != 0 {
		t.Errorf("empty upload = %d, %v", written, err)
	}
	files, err := device.ListFiles(ctx, "", true)
	if err != nil || len(files) != 2 {
		t.Errorf("ListFiles = %v, %v", files, err)
	}

	if err := device.DeleteFile(ctx, "empty", false); err != nil {
		t.Fatal(err)
	}
	var deviceErr *DeviceError
	if err := device.DeleteFile(ctx, "empty", false); !errors.As(err, &deviceErr) {
		t.Errorf("deleting a missing file returned %v", err)
	}
}

func TestDownload(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t)
	fake.files["rec.h5"] = []byte("0123456789abcdefghij")
	fake.files["empty"] = nil
	local := filepath.Join(t.TempDir(), "sub", "rec.h5")

	var last [2]uint64
	size, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{
		Progress: func(done, total uint64) { last = [2]uint64{done, total} },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(local); size != 20 || string(got) != "0123456789abcdefghij" || last != [2]uint64{20, 20} {
		t.Errorf("downloaded %q (%d), last progress %v", got, size, last)
	}
	if exists(local+partialSuffix) || exists(local+stampSuffix) {
		t.Error("partial files left after a complete download")
	}

	// The device sends no chunks for an empty file; it must still appear.
	emptyLocal := filepath.Join(t.TempDir(), "empty")
	if size, err := device.DownloadFile(ctx, "empty", emptyLocal, nil); err != nil || size != 0 || !exists(emptyLocal) {
		t.Errorf("empty download = %d, %v", size, err)
	}

	// A file that is not there leaves nothing behind.
	missing := filepath.Join(t.TempDir(), "missing")
	_, err = device.DownloadFile(ctx, "nope", missing, &DownloadOptions{Stamp: &FileStamp{Size: 1, Modified: 1}})
	if status.Code(err) != codes.NotFound {
		t.Errorf("missing file returned %v", err)
	}
	if exists(missing) || exists(missing+partialSuffix) || exists(missing+stampSuffix) {
		t.Error("a failed download left files behind")
	}
}

func TestDownloadResumes(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t)
	fake.files["rec.h5"] = []byte("0123456789abcdefghij")
	stamp := &FileStamp{Size: 20, Modified: 7}
	local := filepath.Join(t.TempDir(), "rec.h5")

	fake.failReadAt = 8
	if _, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{Stamp: stamp}); status.Code(err) != codes.Unavailable {
		t.Fatalf("interrupted download returned %v", err)
	}
	if got, _ := os.ReadFile(local + partialSuffix); string(got) != "01234567" {
		t.Fatalf("partial holds %q", got)
	}
	if exists(local) {
		t.Fatal("the final file exists after an interrupted download")
	}

	size, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{Stamp: stamp})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(local); size != 20 || string(got) != "0123456789abcdefghij" {
		t.Errorf("resumed download is %q (%d)", got, size)
	}
	if want := []uint64{0, 8}; !reflect.DeepEqual(fake.readOffsets, want) {
		t.Errorf("offsets requested were %v, want %v", fake.readOffsets, want)
	}
}

func TestDownloadRestartsWhenFileChanged(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t)
	fake.files["rec.h5"] = []byte("0123456789abcdefghij")
	local := filepath.Join(t.TempDir(), "rec.h5")

	interrupt := func(stamp *FileStamp) {
		t.Helper()
		fake.mu.Lock()
		fake.failReadAt, fake.readOffsets = 8, nil
		fake.mu.Unlock()
		if _, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{Stamp: stamp, Restart: true}); err == nil {
			t.Fatal("download was not interrupted")
		}
	}

	// The stamp no longer matches: start again rather than splice two files.
	interrupt(&FileStamp{Size: 20, Modified: 7})
	fake.files["rec.h5"] = []byte("ABCDEFGHIJKLMNOPQRSTUVWX")
	if _, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{Stamp: &FileStamp{Size: 24, Modified: 9}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(local); string(got) != "ABCDEFGHIJKLMNOPQRSTUVWX" {
		t.Errorf("file is %q", got)
	}
	if want := []uint64{0, 0}; !reflect.DeepEqual(fake.readOffsets, want) {
		t.Errorf("offsets requested were %v, want %v", fake.readOffsets, want)
	}

	// A partial that cannot be opened for writing must not be left behind
	// under the new stamp, to be continued by a later call.
	os.Remove(local)
	interrupt(&FileStamp{Size: 24, Modified: 9})
	if err := os.Chmod(local+partialSuffix, 0o444); err != nil {
		t.Fatal(err)
	}
	fake.files["rec.h5"] = []byte("a newer version of the recording")
	newer := &FileStamp{Size: 32, Modified: 11}
	if _, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{Stamp: newer}); err != nil {
		if got := resumeOffset(local, newer); got != 0 {
			t.Errorf("a partial of the old file would be continued from byte %d", got)
		}
	} else if got, _ := os.ReadFile(local); string(got) != "a newer version of the recording" {
		t.Errorf("file is %q", got)
	}
	discardPartial(local)

	// No stamp, and the device's file is now shorter than the partial: the
	// device answers OUT_OF_RANGE and the download starts over.
	os.Remove(local)
	interrupt(nil)
	fake.files["rec.h5"] = []byte("xyz")
	if _, err := device.DownloadFile(ctx, "rec.h5", local, nil); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(local); string(got) != "xyz" {
		t.Errorf("file is %q", got)
	}
	if want := []uint64{0, 8, 0}; !reflect.DeepEqual(fake.readOffsets, want) {
		t.Errorf("offsets requested were %v, want %v", fake.readOffsets, want)
	}

	// Restart ignores a partial that could have been continued.
	os.Remove(local)
	fake.files["rec.h5"] = []byte("0123456789abcdefghij")
	interrupt(nil)
	fake.mu.Lock()
	fake.readOffsets = nil
	fake.mu.Unlock()
	if _, err := device.DownloadFile(ctx, "rec.h5", local, &DownloadOptions{Restart: true}); err != nil {
		t.Fatal(err)
	}
	if want := []uint64{0}; !reflect.DeepEqual(fake.readOffsets, want) {
		t.Errorf("offsets requested were %v, want %v", fake.readOffsets, want)
	}
}

func TestDeploy(t *testing.T) {
	ctx := context.Background()
	fake, device, _ := newFake(t)
	fake.deployReply = []*pb.AppDeployResponse{{Message: "verifying"}, {Message: "installed"}}

	content := bytes.Repeat([]byte{0xab}, chunkBytes+10)
	path := filepath.Join(t.TempDir(), "synapse-example-app_0.1.0_arm64.deb")
	os.WriteFile(path, content, 0o644)

	var messages []string
	var sent uint64
	err := device.Deploy(ctx, path, &DeployOptions{
		OnMessage: func(m string) { messages = append(messages, m) },
		Progress:  func(done, total uint64) { sent = done },
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(messages, []string{"verifying", "installed"}) || sent != uint64(len(content)) {
		t.Errorf("messages %v, sent %d", messages, sent)
	}

	if len(fake.deployed) != 3 {
		t.Fatalf("device received %d messages, want metadata and two chunks", len(fake.deployed))
	}
	sum := sha256.Sum256(content)
	metadata := fake.deployed[0].GetMetadata()
	if metadata.GetName() != "synapse-example-app_0.1.0_arm64.deb" || metadata.GetVersion() != "0.1.0" ||
		metadata.GetSize() != uint64(len(content)) || metadata.GetSha256Sum() != hex.EncodeToString(sum[:]) {
		t.Errorf("metadata is %v", metadata)
	}
	received := append(append([]byte(nil), fake.deployed[1].GetFileChunk()...), fake.deployed[2].GetFileChunk()...)
	if !bytes.Equal(received, content) {
		t.Error("device received different bytes")
	}

	fake.deployReply = []*pb.AppDeployResponse{{Status: pb.StatusCode_kInternalError, Message: "dpkg failed"}}
	var deviceErr *DeviceError
	if err := device.Deploy(ctx, path, nil); !errors.As(err, &deviceErr) || deviceErr.Message != "dpkg failed" {
		t.Errorf("failed deploy returned %v", err)
	}
}
