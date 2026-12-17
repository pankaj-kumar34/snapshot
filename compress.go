// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"bytes"
	"compress/zlib"
	"io"
	"os"
)

func newZlibReader(data []byte) ([]byte, error) {
	zr, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return io.ReadAll(zr)
}

// newZlibWriter returns a zlib writer over f. In DurabilityAlways mode the
// file is fsynced when the writer closes so object bytes reach disk.
func newZlibWriter(f *os.File, dur Durability) (io.WriteCloser, error) {
	zw, err := zlib.NewWriterLevel(f, zlib.BestSpeed)
	if err != nil {
		return nil, err
	}
	if dur == DurabilityAlways {
		return syncWriter{zw, f}, nil
	}
	return zw, nil
}

type syncWriter struct {
	zw *zlib.Writer
	f  *os.File
}

func (w syncWriter) Write(p []byte) (int, error) { return w.zw.Write(p) }

func (w syncWriter) Close() error {
	if err := w.zw.Close(); err != nil {
		return err
	}
	return w.f.Sync()
}
