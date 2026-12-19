package edgehost

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A process name or PID alone is not an identity. Bind both the listener
// and its supervisor to one systemd invocation and verified executables.
type unitStatus struct {
	state, invocation, group, install string
	pid                               int
}

type linuxOwner struct {
	dir, machine, boot, role string
}

func (o linuxOwner) unit() string { return "fugue-host-" + o.role + ".service" }

func (o linuxOwner) systemd(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	c := exec.CommandContext(ctx, "/usr/bin/systemctl", append(args, o.unit())...)
	c.Env = []string{"LANG=C", "PATH=/usr/bin:/usr/sbin"}
	raw, err := c.Output()
	if err != nil {
		return "", fmt.Errorf("systemd %s %s: %w", args[0], o.unit(), err)
	}
	return string(raw), nil
}

func (o linuxOwner) status() (unitStatus, error) {
	raw, err := o.systemd("show", "--no-pager", "--property=MainPID,ControlGroup,ActiveState,InvocationID,FragmentPath,NeedDaemonReload,DropInPaths,LoadState,UnitFileState,Job")
	if err != nil {
		return unitStatus{}, err
	}
	return o.parseUnitStatus(raw)
}

func (o linuxOwner) parseUnitStatus(raw string) (unitStatus, error) {
	fields := make(map[string]string)
	for line := range strings.SplitSeq(raw, "\n") {
		k, v, ok := strings.Cut(line, "=")
		if ok {
			fields[k] = v
		}
	}
	if fields["LoadState"] != "loaded" || fields["FragmentPath"] != "/etc/systemd/system/"+o.unit() ||
		fields["DropInPaths"] != o.dropIn() || fields["NeedDaemonReload"] != "no" || fields["Job"] != "" {
		return unitStatus{}, errors.New("unexpected service definition or pending job")
	}
	install := fields["UnitFileState"]
	if install != "disabled" && install != "enabled" {
		return unitStatus{}, errors.New("unexpected service installation state")
	}
	pid, err := strconv.Atoi(fields["MainPID"])
	if err != nil || pid < 0 {
		return unitStatus{}, errors.New("invalid service PID")
	}
	u := unitStatus{state: fields["ActiveState"], invocation: fields["InvocationID"],
		group: fields["ControlGroup"], install: install, pid: pid}
	return u, nil
}

type port struct {
	network string
	number  uint16
}

func ports(role string) []port {
	if role == "edge" {
		return []port{{"tcp", 80}, {"tcp", 443}, {"udp", 443}}
	}
	return []port{{"tcp", 53}, {"udp", 53}}
}

// Check both address families. A foreign listener on the same service
// port blocks transfer, even when SO_REUSEPORT would allow a bind.
func listeners(root string, role string) (map[port][]string, error) {
	active := map[port][]string{}
	required := ports(role)
	for _, table := range []string{"tcp", "tcp6", "udp", "udp6"} {
		network := strings.TrimSuffix(table, "6")
		state := "0A"
		if network == "udp" {
			state = "07"
		}
		f, err := os.Open(filepath.Join(root, "net", table))
		if err != nil {
			return nil, err
		}
		scanner := bufio.NewScanner(f)
		if !scanner.Scan() || !strings.Contains(scanner.Text(), "local_address") {
			f.Close()
			return nil, errors.New("invalid kernel listener table")
		}
		for scanner.Scan() {
			record := strings.Fields(scanner.Text())
			if len(record) < 10 {
				f.Close()
				return nil, errors.New("truncated listener row")
			}
			if record[3] != state {
				continue
			}
			_, value, ok := strings.Cut(record[1], ":")
			num, err := strconv.ParseUint(value, 16, 16)
			if err != nil || !ok {
				f.Close()
				return nil, errors.New("invalid socket port")
			}
			p := port{network, uint16(num)}
			if !slices.Contains(required, p) {
				continue
			}
			if record[9] == "0" {
				f.Close()
				return nil, errors.New("ambiguous socket inode")
			}
			active[p] = append(active[p], record[9])
		}
		f.Close()
		if err := scanner.Err(); err != nil {
			return nil, err
		}
	}
	return active, nil
}

func startTicks(root string) (uint64, error) {
	raw, err := os.ReadFile(filepath.Join(root, "stat"))
	if err != nil {
		return 0, err
	}
	end := strings.LastIndex(string(raw), ") ")
	if end < 0 {
		return 0, errors.New("missing process name")
	}
	fields := strings.Fields(string(raw[end+2:]))
	if len(fields) < 20 {
		return 0, errors.New("missing process start time")
	}
	return strconv.ParseUint(fields[19], 10, 64)
}

type task struct {
	pid     int
	started uint64
	binary  string
	sockets map[string]bool
}

func inspectTask(pid int, expected, group string) (task, error) {
	root := "/proc/" + strconv.Itoa(pid)
	t := task{pid: pid, sockets: map[string]bool{}}
	start, err := startTicks(root)
	if err != nil || start == 0 {
		return t, errors.New("unobserved process start")
	}
	t.started = start
	cg, err := os.ReadFile(filepath.Join(root, "cgroup"))
	if err != nil || strings.TrimSpace(string(cg)) != "0::"+group {
		return t, errors.New("process outside service")
	}
	link := filepath.Join(root, "exe")
	path, err := os.Readlink(link)
	if err != nil || path != expected {
		return t, errors.New("unexpected executable path")
	}
	fi, err := os.Stat(link)
	active, err2 := os.Stat(expected)
	if err != nil || err2 != nil || !os.SameFile(fi, active) {
		return t, errors.New("executable replaced")
	}
	t.binary, err = fileHash(link, 256<<20)
	if err != nil {
		return t, err
	}
	dir := filepath.Join(root, "fd")
	files, err := os.ReadDir(dir)
	if err != nil {
		return t, err
	}
	for _, entry := range files {
		target, err := os.Readlink(filepath.Join(dir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return t, err
		}
		if n, ok := strings.CutPrefix(target, "socket:["); ok && strings.HasSuffix(n, "]") {
			t.sockets[strings.TrimSuffix(n, "]")] = true
		}
	}
	if again, err := startTicks(root); err != nil || again != start {
		return t, errors.New("process identity changed")
	}
	return t, nil
}

func socketDigest(role, engine string, active map[port][]string, main, proxy task) (string, error) {
	var records []string
	for _, p := range ports(role) {
		owner := main
		if engine == "haproxy" && p.number == 443 {
			owner = proxy
		}
		ids := active[p]
		if len(ids) == 0 {
			return "", errors.New("missing role listener")
		}
		for _, id := range ids {
			if !owner.sockets[id] {
				return "", errors.New("unrecognized port owner")
			}
			records = append(records, fmt.Sprintf("%s/%d/%s/%d/%d/%s", p.network, p.number, id, owner.pid, owner.started, owner.binary))
		}
	}
	slices.Sort(records)
	raw, _ := json.Marshal(records)
	return digest(raw), nil
}

func (o linuxOwner) observe() (Observation, error) {
	live := Observation{Machine: o.machine, Boot: o.boot, Role: o.role, Current: Selection{Engine: "off"}}
	dir := filepath.Join(o.dir, "selected")
	rel, err := os.Readlink(dir)
	if err == nil {
		n, err := strconv.ParseUint(filepath.Base(rel), 10, 64)
		if err != nil || n == 0 || rel != "generations/"+strconv.FormatUint(n, 10) {
			return live, errors.New("unexpected selection path")
		}
		if _, err := readDocument(filepath.Join(dir, "selection.json"), &live.Current); err != nil {
			return live, err
		}
		if live.Current.Generation != n {
			return live, errors.New("selection generation changed")
		}
		if err := o.verify(live.Current); err != nil {
			return live, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return live, err
	}
	u, err := o.status()
	if err != nil {
		return live, err
	}
	active, err := listeners("/proc", o.role)
	if err != nil {
		return live, err
	}
	if (u.state == "inactive" || u.state == "failed") && u.pid == 0 && len(active) == 0 {
		live.Vacant = live.Current.Engine != "off"
		return live, nil
	}
	if live.Current.Engine == "off" || u.state != "active" || u.install != "enabled" || u.pid <= 1 || u.invocation == "" || u.group != "/system.slice/"+o.unit() {
		return live, errors.New("ambiguous service or listener")
	}
	base := filepath.Join(o.dir, rel, "bin")
	main, err := inspectTask(u.pid, filepath.Join(base, "fugue-"+o.role), u.group)
	if err != nil {
		return live, err
	}
	var proxy task
	processes, err := os.ReadFile(filepath.Join("/sys/fs/cgroup", u.group, "cgroup.procs"))
	if err != nil {
		return live, err
	}
	pids := strings.Fields(string(processes))
	if !slices.Contains(pids, strconv.Itoa(u.pid)) {
		return live, errors.New("missing supervisor")
	}
	if live.Current.Engine == "haproxy" {
		if len(pids) != 2 {
			return live, errors.New("unexpected HAProxy group")
		}
		for _, id := range pids {
			n, err := strconv.Atoi(id)
			if err != nil {
				return live, err
			}
			if n == u.pid {
				continue
			}
			proxy, err = inspectTask(n, filepath.Join(base, "haproxy"), u.group)
			if err != nil {
				return live, err
			}
		}
	} else if len(pids) != 1 {
		return live, errors.New("unexpected process in service")
	}
	live.Started, live.Executable, live.Invocation = main.started, main.binary, u.invocation
	live.Sockets, err = socketDigest(o.role, live.Current.Engine, active, main, proxy)
	if err != nil {
		return live, err
	}
	if current, err := o.status(); err != nil || current != u {
		return live, errors.New("unstable service invocation")
	}
	return live, nil
}

func (o linuxOwner) vacant() error {
	u, err := o.status()
	if err != nil {
		return err
	}
	if u.pid != 0 || (u.state != "inactive" && u.state != "failed") {
		return errors.New("waiting for service to drain")
	}
	active, err := listeners("/proc", o.role)
	if err != nil {
		return err
	}
	if len(active) > 0 {
		return errors.New("listener still active")
	}
	return nil
}

func (o linuxOwner) stop(want Observation) error {
	live, err := o.observe()
	if err != nil || live != want {
		return errors.New("predecessor changed before stop")
	}
	_, err = o.systemd("stop")
	return err
}

func (o linuxOwner) start(want Selection) error {
	if err := o.verify(want); err != nil {
		return err
	}
	if err := o.vacant(); err != nil {
		return err
	}
	// A disabled, inactive unit may have been unloaded. Enroll it only
	// after the signed selection and before touching its restart budget.
	// Conditions and check-selected still fence every subsequent boot.
	unit, err := o.status()
	if err != nil {
		return err
	}
	if unit.install == "disabled" {
		if _, err := o.systemd("enable"); err != nil {
			return err
		}
		if err := o.vacant(); err != nil {
			return err
		}
	}
	// systemd counts normal starts too. Give the newly authorized
	// generation its own crash budget, only after the exact predecessor
	// is gone. Automatic restarts never pass through this path.
	if _, err := o.systemd("reset-failed"); err != nil {
		return err
	}
	if _, err := o.systemd("start"); err != nil {
		return err
	}
	// Type=exec only proves execve. The controller must not perform its
	// final read while the service is still fetching routes and binding.
	// Wait for the first invocation only. Never issue a second start.
	first, err := o.status()
	if err != nil || first.state != "active" || first.install != "enabled" || first.pid <= 1 || first.invocation == "" {
		return errors.New("new service invocation is not active")
	}
	deadline := time.Now().Add(30 * time.Second)
	for pause := 100 * time.Millisecond; ; pause = min(2*pause, 2*time.Second) {
		live, readErr := o.observe()
		if readErr == nil {
			if !live.Vacant && live.Current == want && live.Invocation == first.invocation {
				return nil
			}
			return errors.New("unexpected listener after service start")
		}
		u, err := o.status()
		if err != nil || u != first {
			return errors.New("service invocation changed during launch")
		}
		if time.Until(deadline) <= pause {
			return fmt.Errorf("waiting for new listener: %w", readErr)
		}
		time.Sleep(pause)
	}
}
