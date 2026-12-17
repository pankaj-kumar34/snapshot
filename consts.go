// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import "time"

const (
	// dirPerm and filePerm are standard permissions for store internals.
	dirPerm  = 0o755
	filePerm = 0o644

	// sha1HexLen is the hex-encoded length of a SHA-1 git object ID.
	sha1HexLen = 40
	// sha1RawLen is the raw byte length of a SHA-1 git object ID.
	sha1RawLen = 20
	// hexNibbleShift/Mask extract the low/high nibble of a byte for hex encoding.
	hexNibbleShift = 4
	hexNibbleMask  = 0xf
	// gitHeaderMaxLen bounds "<kind> <size>\0" framing for object writes.
	gitHeaderMaxLen = 32

	// modeFile / modeExecutable are git tree modes for regular files.
	modeFile       = "100644"
	modeExecutable = "100755"

	// defaultMaxFileSize is the per-file capture limit (10MB).
	defaultMaxFileSize = 10 << 20

	// parallelHashThreshold is the minimum batch size before the read+hash
	// worker pool engages; below it serial is faster.
	parallelHashThreshold = 8
	// defaultHashWorkers is the pool size cap (min with runtime.NumCPU).
	defaultHashWorkers = 8

	// git pack/idx format constants.
	packIdxFanoutCount = 256  // fanout table entries in a v2 idx
	packTypeMask       = 0x07 // object type bits in the pack header byte
	packSizeLowMask    = 0x0f // size low nibble in the first header byte
	packSizeContMask   = 0x7f // size continuation bits
	packSizeContHigh   = 0x80 // size continuation marker bit
	packHeaderShift    = 4    // type/size field shift in first header byte
	packSizeShift      = 7    // varint continuation shift
	packReadChunk      = 4096 // read buffer for inflating packed payloads
	packSHA1Nib        = 0x78 // zlib magic first byte

	// eventBufferSize bounds the harness event channel.
	eventBufferSize = 64

	// defaultDebounce is the quiet period after fs events before snapshotting.
	defaultDebounce = 200 * time.Millisecond

	// maxLCSTable caps the line-diff dynamic programming table size.
	maxLCSTable = 25_000_000
)
