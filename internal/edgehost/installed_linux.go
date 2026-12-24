package edgehost

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"fugue/internal/lkgcache"
	contract "fugue/internal/staticedgecontract"
	"golang.org/x/sys/unix"
)

const stateDir = "/var/lib/fugue-host"
const trustDir = "/etc/fugue-host"

func owned(path string, dir bool) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if fi.Sys().(*syscall.Stat_t).Uid != 0 || fi.Mode().Perm()&0022 != 0 || dir != fi.IsDir() || !dir && !fi.Mode().IsRegular() {
		return fmt.Errorf("not a root-controlled path: %s", filepath.Base(path))
	}
	return nil
}

func trustedText(path string) (string, error) {
	if err := owned(path, false); err != nil {
		return "", err
	}
	value, err := os.ReadFile(path)
	if err != nil || len(value) == 0 || len(value) > 4096 {
		return "", errors.New("missing enrollment")
	}
	return strings.TrimSpace(string(value)), nil
}

func (o linuxOwner) verify(sel Selection) error {
	if sel == (Selection{Engine: "off"}) {
		return nil
	}
	dir := filepath.Join(o.dir, "generations", strconv.FormatUint(sel.Generation, 10))
	if err := owned(filepath.Dir(dir), true); err != nil {
		return err
	}
	return o.verifyDir(dir, sel)
}

func (o linuxOwner) verifyDir(dir string, sel Selection) error {
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := owned(path, entry.IsDir()); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if rel == o.role+".env" || strings.HasPrefix(rel, "authority/") || strings.HasPrefix(rel, "identity/") {
			info, err := entry.Info()
			if err != nil || info.Mode().Perm()&0007 != 0 {
				return errors.New("publicly readable service inputs")
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	var actual Selection
	if _, err := readDocument(filepath.Join(dir, "selection.json"), &actual); err != nil || actual != sel {
		return errors.New("generation metadata mismatch")
	}
	h, err := VerifyPackage(dir, sel.Revision)
	if err != nil || h != sel.Manifest {
		return errors.New("host package mismatch")
	}
	cfg, err := installedConfiguration(dir, o.role, sel.Engine)
	if err != nil {
		return err
	}
	if cfg != sel.Configuration {
		return errors.New("configuration digest mismatch")
	}
	if sel.Engine == "off" {
		return nil
	}
	for name, local := range map[string]string{"units/" + o.unit(): "/etc/systemd/system/" + o.unit(), "budget.conf": o.dropIn()} {
		if err := owned(local, false); err != nil {
			return err
		}
		want, err := fileHash(filepath.Join(dir, name), 128<<10)
		got, err2 := fileHash(local, 128<<10)
		if err != nil || err2 != nil || want != got {
			return errors.New("installed unit differs from staged unit or budget")
		}
	}
	return nil
}

func (o linuxOwner) dropIn() string { return "/etc/systemd/system/" + o.unit() + ".d/budget.conf" }

// The owner credential is enrolled out of band, never learned from the
// archive, a serving process, a caller's environment or a selected symlink.
func enrolled(role string) (linuxOwner, ed25519.PublicKey, error) {
	owner := linuxOwner{role: role, dir: filepath.Join(stateDir, role)}
	if role != "edge" && role != "dns" {
		return owner, nil, errors.New("invalid role")
	}
	for _, dir := range []string{stateDir, trustDir, owner.dir} {
		if err := owned(dir, true); err != nil {
			return owner, nil, err
		}
	}
	machine, err := trustedText(filepath.Join(trustDir, "machine-id"))
	if err != nil || machine == "" {
		return owner, nil, errors.New("missing machine identity")
	}
	boot, err := trustedText("/proc/sys/kernel/random/boot_id")
	if err != nil || boot == "" {
		return owner, nil, errors.New("unknown boot identity")
	}
	owner.machine, owner.boot = machine, boot
	key, err := trustedText(filepath.Join(trustDir, "fleet.pem"))
	if err != nil {
		return owner, nil, err
	}
	pub, err := contract.ParsePublicKeyPEM([]byte(key))
	return owner, pub, err
}

// Offline enrollment may pin the previous launch for each selected role.
// The hash covers the signed file, including the machine and release. Only
// check-selected reads it. The journal still decides whether it may run.
func launchKey(role, trust, authorization string, active ed25519.PublicKey) (ed25519.PublicKey, error) {
	if (role != "edge" && role != "dns") || !digestPattern.MatchString(authorization) {
		return nil, errors.New("invalid launch digest")
	}
	pin := filepath.Join(trust, role+"-launch-"+authorization+".pem")
	raw, err := trustedText(pin)
	if os.IsNotExist(err) {
		return active, nil
	}
	if err != nil {
		return nil, err
	}
	return contract.ParsePublicKeyPEM([]byte(raw))
}

// DNS may leave the cluster while other roles remain there. Edge cannot
// change ownership or restart after a reboot if the cluster fence is lost.
// Inventory and staging do not acquire any public ports.
func checkFence(role, action, root string) error {
	if role == "dns" || action == "observe" || action == "stage" {
		return nil
	}
	if err := owned(filepath.Join(root, "cluster.fenced"), false); err != nil {
		return errors.New("cluster execution still enabled")
	}
	return nil
}

// Execute is deliberately local. Even a privileged caller cannot supply
// shell commands, unit names, a different root, or an alternate trust key.
func Execute(action, role string) (any, error) {
	if action == "check-selected" {
		o, key, err := enrolled(role)
		if err != nil {
			return nil, err
		}
		if err := checkFence(role, action, stateDir); err != nil {
			return nil, err
		}
		dir := filepath.Join(o.dir, "selected")
		var r Release
		authorization, err := readDocument(filepath.Join(dir, "authorization.json"), &r)
		if err != nil {
			return nil, err
		}
		link, err := os.Readlink(dir)
		if err != nil || link != "generations/"+strconv.FormatUint(r.Generation, 10) || r.Engine == "off" || r.Role != o.role {
			return nil, errors.New("wrong launch selection")
		}
		path := filepath.Join(o.dir, "handoff.json")
		if err := owned(path, false); err != nil {
			return nil, err
		}
		var j Journal
		if _, err = readDocument(path, &j); err != nil {
			return nil, err
		}
		key, err = launchKey(role, trustDir, authorization, key)
		if err != nil {
			return nil, err
		}
		if err = j.permits(r, key, o.machine); err != nil {
			return nil, err
		}
		if err = o.verify(r.target()); err != nil {
			return nil, err
		}
		return map[string]string{"verified": r.Manifest}, nil
	}
	return ExecuteCommand(Command{Action: action, Role: role})
}

func ExecuteCommand(c Command) (any, error) {
	action, role := c.Action, c.Role
	if os.Geteuid() != 0 {
		return nil, errors.New("manager must run as root")
	}
	o, key, err := enrolled(role)
	if err != nil {
		return nil, err
	}
	if c.Machine != "" && o.machine != c.Machine {
		return nil, errors.New("enrollment mismatch")
	}
	lock, err := os.OpenFile(filepath.Join(stateDir, "ownership.lock"), os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, err
	}
	if err := checkFence(role, action, stateDir); err != nil {
		return nil, err
	}
	m := manager{dir: o.dir, key: key, owner: o, now: time.Now}
	switch action {
	case "observe":
		state, _, err := m.read()
		return state, err
	case "resolve":
		var e Evidence
		if c.Evidence != nil {
			e = *c.Evidence
		} else if _, err = readDocument(filepath.Join(o.dir, "evidence.json"), &e); err != nil {
			return nil, err
		}
		if err = m.resolve(e); err != nil {
			return nil, err
		}
		return result(e.Transaction), nil
	case "stage", "plan", "apply":
		var r Release
		if c.Release != nil {
			r = *c.Release
		} else if _, err = readDocument(filepath.Join(o.dir, "release.json"), &r); err != nil {
			return nil, err
		}
		if r.Role != role {
			return nil, errors.New("role mismatch")
		}
		if action == "stage" {
			if err = r.verifyStage(key, o.machine, o.boot, time.Now()); err != nil {
				return nil, err
			}
			if err = o.stage(r); err != nil {
				return nil, err
			}
			return map[string]string{"staged": r.Manifest}, nil
		}
		var report Withdrawal
		if c.Withdrawal != nil {
			report = *c.Withdrawal
		} else {
			receipt := filepath.Join(o.dir, "withdrawal.json")
			if err = owned(receipt, false); err != nil {
				return nil, err
			}
			if _, err = readDocument(receipt, &report); err != nil {
				return nil, err
			}
		}
		if err = report.check(r, m.now()); err != nil {
			return nil, err
		}
		withdrawal := report.Digest()
		var staged Release
		authorization := filepath.Join(o.dir, "generations", strconv.FormatUint(r.Generation, 10), "authorization.json")
		if _, err = readDocument(authorization, &staged); err != nil || staged.verifyIdentity(key, o.machine) != nil || staged.target() != r.target() || staged.Role != role {
			return nil, errors.New("different staged selection")
		}
		if action == "plan" {
			return m.plan(r, withdrawal)
		}
		// Staging may precede the withdrawal window. Seal its exact fresh
		// release before any service transition, never update a live selection.
		if !staged.equal(r) {
			if _, err = m.plan(r, withdrawal); err != nil {
				return nil, err
			}
			if err = writeAuthorization(filepath.Dir(authorization), r); err != nil {
				return nil, err
			}
		}
		if err = m.apply(r, withdrawal); err != nil {
			return nil, err
		}
		return result(digest(r.message())), nil
	}
	return nil, errors.New("unknown host management action")
}

func result(tx string) any { return map[string]string{"transaction": tx, "next": "observe"} }

func writeSelection(dir string, r Release) error {
	raw, err := json.Marshal(r.target())
	if err != nil {
		return err
	}
	if err = lkgcache.AtomicWriteFile(filepath.Join(dir, "selection.json"), raw, 0644); err != nil {
		return err
	}
	return writeAuthorization(dir, r)
}

func writeAuthorization(dir string, r Release) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return lkgcache.AtomicWriteFile(filepath.Join(dir, "authorization.json"), raw, 0644)
}
