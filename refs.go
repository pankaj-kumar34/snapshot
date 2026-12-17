// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// writeRef stores a stream head commit hash.
func writeRef(dir, stream, hash string) error {
	if err := validateStreamName(stream); err != nil {
		return err
	}
	path := refPath(dir, stream)
	if err := os.MkdirAll(filepath.Dir(path), dirPerm); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(hash + "\n"); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// readRef loads a stream head commit hash. Returns ErrNotFound if unset.
func readRef(dir, stream string) (string, error) {
	if err := validateStreamName(stream); err != nil {
		return "", err
	}
	data, err := os.ReadFile(refPath(dir, stream))
	if err != nil {
		if os.IsNotExist(err) {
			return "", ErrNotFound
		}
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func refPath(dir, stream string) string {
	safe := strings.NewReplacer("/", "_", "\\", "_", "..", "_").Replace(stream)
	return filepath.Join(dir, "refs", "streams", safe)
}

func validateStreamName(stream string) error {
	if stream == "" {
		return errors.New("snapshot: empty stream name")
	}
	if strings.ContainsAny(stream, "\x00") {
		return errors.New("snapshot: invalid stream name")
	}
	return nil
}

var _ = fmt.Sprintf
