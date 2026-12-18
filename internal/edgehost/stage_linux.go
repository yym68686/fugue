package edgehost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"fugue/internal/controlbootstrap"
	"fugue/internal/lkgcache"
)

type archiveSource struct {
	URL     string `json:"url"`
	Address string `json:"address"`
}

func (o linuxOwner) openArchive() (io.ReadCloser, error) {
	path := filepath.Join(o.dir, "incoming", "package.tar.gz")
	if err := owned(path, false); err == nil {
		return os.Open(path)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	// A site can serve the public, credential-free package on its management
	// network. Authenticity is checked separately against the signed manifest.
	src := filepath.Join(o.dir, "incoming", "source.json")
	if err := owned(src, false); err != nil {
		return nil, err
	}
	var source archiveSource
	if _, err := readDocument(src, &source); err != nil {
		return nil, err
	}
	ca := filepath.Join(trustDir, "artifacts.pem")
	if err := owned(ca, false); err != nil {
		return nil, err
	}
	tr, err := controlbootstrap.Transport(source.URL, source.Address, ca, 10*time.Second)
	if err != nil {
		return nil, err
	}
	tr.DisableKeepAlives = true
	client := &http.Client{Transport: tr, Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, source.URL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK || resp.ContentLength > 256<<20 {
		resp.Body.Close()
		return nil, errors.New("artifact download refused")
	}
	return resp.Body, nil
}

// Copy only the enrolled role's private inputs. The service group has
// read-only access. Neither service can write a future generation.
func copyInputs(src, dst string, gid int) error {
	if gid <= 0 {
		return errors.New("unprivileged role group required")
	}
	return filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err = owned(path, entry.IsDir()); err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			if err = os.Mkdir(target, 0750); err != nil {
				return err
			}
		} else {
			info, err := entry.Info()
			if err != nil || info.Size() > 1<<20 || info.Mode().Perm()&0007 != 0 {
				return errors.New("invalid private input")
			}
			value, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if err = lkgcache.AtomicWriteFile(target, value, 0640); err != nil {
				return err
			}
		}
		return os.Chown(target, 0, gid)
	})
}

func (o linuxOwner) stage(r Release) error {
	input := filepath.Join(o.dir, "incoming")
	if err := owned(input, true); err != nil {
		return err
	}
	parent := filepath.Join(o.dir, "generations")
	if err := os.MkdirAll(parent, 0750); err != nil {
		return err
	}
	if err := owned(parent, true); err != nil {
		return err
	}
	final := filepath.Join(parent, strconv.FormatUint(r.Generation, 10))
	if _, err := os.Lstat(final); err == nil {
		return o.verify(r.target())
	} else if !os.IsNotExist(err) {
		return err
	}
	fi, err := os.Stat(o.dir)
	if err != nil {
		return err
	}
	gid := int(fi.Sys().(*syscall.Stat_t).Gid)
	if gid <= 0 {
		return errors.New("missing role group")
	}
	if err = os.Chown(parent, 0, gid); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".stage-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	archive, err := o.openArchive()
	if err != nil {
		return err
	}
	defer archive.Close()
	if err = extract(tmp, archive); err != nil {
		return err
	}
	h, err := VerifyPackage(tmp, r.Revision)
	if err != nil || h != r.Manifest {
		return errors.New("unexpected archive manifest")
	}
	cfg, err := Configuration(input, o.role, r.Engine)
	if err != nil {
		return err
	}
	if cfg != r.Configuration {
		return errors.New("input digest differs from release")
	}
	if r.Engine != "off" {
		for _, name := range []string{o.role + ".env", "authority", "identity", "budget.conf"} {
			if name == "identity" && o.role == "dns" {
				continue
			}
			if err = copyInputs(filepath.Join(input, name), filepath.Join(tmp, name), gid); err != nil {
				return fmt.Errorf("stage %s: %w", name, err)
			}
		}
	}
	if err = writeSelection(tmp, r); err != nil {
		return err
	}
	if err = o.verifyDir(tmp, r.target()); err != nil {
		return err
	}
	if err = os.Chown(tmp, 0, gid); err != nil {
		return err
	}
	if err = os.Chmod(tmp, 0750); err != nil {
		return err
	}
	for _, name := range []string{"bin", "units", "."} {
		if err = syncDir(filepath.Join(tmp, name)); err != nil {
			return err
		}
	}
	if err = os.Rename(tmp, final); err != nil {
		return err
	}
	return syncDir(parent)
}
