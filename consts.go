package snapshot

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

	// modeFile / modeExecutable / modeTree are git tree modes.
	modeFile       = "100644"
	modeExecutable = "100755"
	modeTree       = "40000"

	// defaultMaxFileSize is the per-file capture limit (10MB).
	defaultMaxFileSize = 10 << 20

	// parallelHashThreshold is the minimum batch size before the read+hash
	// worker pool engages; below it serial is faster.
	parallelHashThreshold = 8
	// defaultHashWorkers is the pool size cap (min with runtime.NumCPU).
	defaultHashWorkers = 8
)
