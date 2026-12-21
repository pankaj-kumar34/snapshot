package snapshot

import (
	"bytes"
	"compress/zlib"
	"io"
	"os"
	"sync"
)

var zlibWriterPool = sync.Pool{
	New: func() any {
		zw, err := zlib.NewWriterLevel(io.Discard, zlib.BestSpeed)
		if err != nil {
			return nil
		}
		return zw
	},
}

func newZlibReader(data []byte) ([]byte, error) {
	zr, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return io.ReadAll(zr)
}

// newZlibWriter returns a pooled zlib writer over f. In DurabilityAlways mode
// the file is fsynced when the writer closes so object bytes reach disk.
func newZlibWriter(f *os.File, dur Durability) (io.WriteCloser, error) {
	var zw *zlib.Writer
	if v := zlibWriterPool.Get(); v != nil {
		if w, ok := v.(*zlib.Writer); ok && w != nil {
			zw = w
			zw.Reset(f)
		}
	}
	if zw == nil {
		var err error
		zw, err = zlib.NewWriterLevel(f, zlib.BestSpeed)
		if err != nil {
			return nil, err
		}
	}
	if dur == DurabilityAlways {
		return syncWriter{zw, f}, nil
	}
	return pooledZlibWriter{zw}, nil
}

type pooledZlibWriter struct {
	zw *zlib.Writer
}

func (w pooledZlibWriter) Write(p []byte) (int, error) { return w.zw.Write(p) }

func (w pooledZlibWriter) Close() error {
	err := w.zw.Close()
	if err == nil {
		w.zw.Reset(io.Discard)
		zlibWriterPool.Put(w.zw)
	}
	return err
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
	w.zw.Reset(io.Discard)
	zlibWriterPool.Put(w.zw)
	return w.f.Sync()
}
