package synapse

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// Files on a device are reached through the same service, and so the same
// pairing token, as everything else. Paths are relative to the device's data
// root and cannot leave it.

// chunkBytes is the size of the pieces a file is sent in. It is well under
// gRPC's default 4 MB message limit.
const chunkBytes = 1 << 20

const (
	partialSuffix = ".partial"
	stampSuffix   = ".partial.json"
)

// FileStamp identifies one version of a file on the device: its size and
// modification time as ListFiles reports them.
type FileStamp struct {
	Size     uint64 `json:"size"`
	Modified uint64 `json:"modified"`
}

// StampOf returns the stamp of a ListFiles entry.
func StampOf(file *pb.ListFilesResponse_File) FileStamp {
	return FileStamp{Size: file.GetSizeBytes(), Modified: file.GetModified()}
}

// ListFiles lists a directory on the device. An empty path is the data root.
func (d *Device) ListFiles(ctx context.Context, path string, recursive bool) ([]*pb.ListFilesResponse_File, error) {
	response, err := d.rpc.ListFiles(ctx, &pb.ListFilesRequest{Path: path, Recursive: recursive})
	if err != nil {
		return nil, err
	}
	return response.GetFiles(), nil
}

// DeleteFile deletes a file, or with recursive a directory and its contents.
func (d *Device) DeleteFile(ctx context.Context, path string, recursive bool) error {
	response, err := d.rpc.DeleteFile(ctx, &pb.DeleteFileRequest{Path: path, Recursive: recursive})
	if err != nil {
		return err
	}
	if code := response.GetStatusCode(); code != pb.StatusCode_kOk {
		return &DeviceError{Code: code, Message: "could not delete " + path}
	}
	return nil
}

// ReadFile copies a file from the device to w, starting at offset, and
// returns the number of bytes copied. progress, if not nil, is called after
// each chunk with the position reached and the file's size.
func (d *Device) ReadFile(ctx context.Context, path string, offset uint64, w io.Writer, progress func(done, total uint64)) (uint64, error) {
	// Cancelling on return stops the device sending if w fails part way.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := d.rpc.ReadFile(ctx, &pb.ReadFileRequest{Path: path, StartOffsetBytes: offset})
	if err != nil {
		return 0, err
	}
	var copied uint64
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			return copied, nil
		}
		if err != nil {
			return copied, err
		}
		n, err := w.Write(chunk.GetData())
		copied += uint64(n)
		if err == nil && n < len(chunk.GetData()) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return copied, err
		}
		if progress != nil {
			progress(offset+copied, chunk.GetFileSizeBytes())
		}
	}
}

// DownloadOptions adjusts DownloadFile. The zero value resumes an interrupted
// download and trusts whatever partial file it finds.
type DownloadOptions struct {
	// Stamp is the version of the device's file being downloaded, from
	// StampOf. With it, a partial download of an older version of the file is
	// started again instead of continued.
	Stamp *FileStamp

	// Restart discards any partial download and starts from the beginning.
	Restart bool

	// Progress is called after each chunk with the bytes present locally and
	// the file's size.
	Progress func(done, total uint64)
}

// DownloadFile downloads a file from the device to localPath and returns its
// size.
//
// The bytes go to "<localPath>.partial", which replaces localPath only when
// the download is complete, so localPath is never half written. A download
// that is interrupted leaves the partial file behind and the next call
// continues it.
func (d *Device) DownloadFile(ctx context.Context, remotePath, localPath string, opts *DownloadOptions) (uint64, error) {
	if opts == nil {
		opts = &DownloadOptions{}
	}
	partial := localPath + partialSuffix
	stampPath := localPath + stampSuffix

	var start uint64
	if !opts.Restart {
		start = resumeOffset(localPath, opts.Stamp)
	}
	absolute, err := filepath.Abs(localPath)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0o755); err != nil {
		return 0, err
	}
	if start == 0 {
		// Before the new stamp is written: a partial of another version must
		// never be left carrying this version's stamp, or a later call would
		// continue it.
		if err := os.Remove(partial); err != nil && !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
	}
	if opts.Stamp != nil {
		encoded, err := json.Marshal(opts.Stamp)
		if err != nil {
			return 0, err
		}
		if err := os.WriteFile(stampPath, encoded, 0o644); err != nil {
			return 0, err
		}
	} else if err := os.Remove(stampPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err // it would describe some other download
	}

	size, err := d.fetch(ctx, remotePath, partial, start, opts.Progress)
	if err != nil && start > 0 && status.Code(err) == codes.OutOfRange {
		// The device's file is now shorter than the partial: it was replaced
		// since the interrupted download, so the partial is of another file.
		size, err = d.fetch(ctx, remotePath, partial, 0, opts.Progress)
	}
	if err != nil {
		// The partial is created before the first chunk arrives, but errors
		// such as "no such file" only arrive after. With nothing received
		// there is nothing to resume.
		if info, statErr := os.Stat(partial); statErr != nil || info.Size() == 0 {
			discardPartial(localPath)
		}
		return 0, err
	}

	if err := os.Rename(partial, localPath); err != nil {
		return 0, err
	}
	discardPartial(localPath) // only the stamp is left
	return size, nil
}

// resumeOffset is how many bytes of this version of the file are already
// downloaded. Continuing a partial of a file that has since been replaced
// would splice two files together, so without a matching stamp the answer is
// zero; with no stamp to compare, the partial's size is trusted.
func resumeOffset(localPath string, stamp *FileStamp) uint64 {
	info, err := os.Stat(localPath + partialSuffix)
	if err != nil {
		return 0
	}
	if stamp == nil {
		return uint64(info.Size())
	}
	encoded, err := os.ReadFile(localPath + stampSuffix)
	if err != nil {
		return 0
	}
	var saved FileStamp
	if json.Unmarshal(encoded, &saved) != nil || saved != *stamp {
		return 0
	}
	return uint64(info.Size())
}

func discardPartial(localPath string) {
	os.Remove(localPath + partialSuffix)
	os.Remove(localPath + stampSuffix)
}

func (d *Device) fetch(ctx context.Context, remotePath, partial string, start uint64, progress func(done, total uint64)) (size uint64, err error) {
	// Opened before the first chunk: the device sends no chunks for an empty
	// file, and that file still has to exist afterwards.
	flags := os.O_WRONLY | os.O_CREATE
	if start == 0 {
		flags |= os.O_TRUNC
	}
	file, err := os.OpenFile(partial, flags, 0o644)
	if err != nil {
		return 0, err
	}
	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
	}()
	if _, err := file.Seek(int64(start), io.SeekStart); err != nil {
		return 0, err
	}
	copied, err := d.ReadFile(ctx, remotePath, start, file, progress)
	return start + copied, err
}

// WriteFile writes everything read from r to a file on the device and returns
// the number of bytes the device wrote. progress, if not nil, is called after
// each chunk with the bytes sent so far.
func (d *Device) WriteFile(ctx context.Context, remotePath string, r io.Reader, progress func(sent uint64)) (uint64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := d.rpc.WriteFile(ctx)
	if err != nil {
		return 0, err
	}
	// The first message carries the path and no data, so the device can open
	// the target before any bytes arrive.
	err = stream.Send(&pb.WriteFileRequest{Path: remotePath})
	var sent uint64
	buffer := make([]byte, chunkBytes)
	for err == nil {
		n, readErr := io.ReadFull(r, buffer)
		if n > 0 {
			if err = stream.Send(&pb.WriteFileRequest{Data: buffer[:n]}); err != nil {
				break
			}
			sent += uint64(n)
			if progress != nil {
				progress(sent)
			}
		}
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			return 0, readErr
		}
	}
	// A failed Send reports io.EOF; the device's reason comes from the reply.
	if err != nil && err != io.EOF {
		return 0, err
	}
	response, err := stream.CloseAndRecv()
	if err != nil {
		return 0, err
	}
	return response.GetBytesWritten(), nil
}

// UploadFile uploads a local file to the device and returns the number of
// bytes the device wrote. progress, if not nil, is called after each chunk
// with the bytes sent and the file's size.
func (d *Device) UploadFile(ctx context.Context, localPath, remotePath string, progress func(sent, total uint64)) (uint64, error) {
	file, err := os.Open(localPath)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	var report func(uint64)
	if progress != nil {
		report = func(sent uint64) { progress(sent, uint64(info.Size())) }
	}
	return d.WriteFile(ctx, remotePath, file, report)
}
