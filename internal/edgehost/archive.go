package edgehost

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Extract only the fixed payload in a new directory. Never honor archive
// paths, link metadata or ownership outside this allowlist.
func extract(dir string, reader io.Reader) error {
	z, err := gzip.NewReader(io.LimitReader(reader, 256<<20))
	if err != nil {
		return err
	}
	defer z.Close()
	for _, name := range []string{"bin", "units"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0755); err != nil {
			return err
		}
	}
	remain := int64(512 << 20)
	tr := tar.NewReader(io.LimitReader(z, remain+(1<<20)))
	seen := map[string]bool{}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if seen[h.Name] {
			return errors.New("duplicate package entry")
		}
		seen[h.Name] = true
		if h.Typeflag == tar.TypeDir && (h.Name == "units/" || h.Name == "bin/") {
			continue
		}
		if h.Typeflag != tar.TypeReg || h.Size <= 0 || h.Size > 256<<20 || h.Size > remain || h.Name != "manifest.json" && !slices.Contains(allowedFiles, h.Name) {
			return errors.New("unexpected package entry")
		}
		mode := os.FileMode(0644)
		if strings.HasPrefix(h.Name, "bin/") {
			mode = 0755
		}
		f, err := os.OpenFile(filepath.Join(dir, h.Name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		if err != nil {
			return err
		}
		_, err = io.CopyN(f, tr, h.Size)
		if err == nil {
			err = f.Sync()
		}
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return err
		}
		remain -= h.Size
	}
	if !seen["manifest.json"] {
		return errors.New("missing package manifest")
	}
	for _, name := range allowedFiles {
		if !seen[name] {
			return errors.New("incomplete package")
		}
	}
	return nil
}
