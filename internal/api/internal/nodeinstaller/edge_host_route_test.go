package nodeinstaller

import (
	"os/exec"
	"strings"
	"testing"
)

// Execute the embedded updater. Never invoke systemd, ip or iptables on the
// test host. The caller must observe a hit before issuing a successful receipt.
func TestEdgeHostPrivatePath(t *testing.T) {
	payload := edgeExitPython + "\n" + edgeFencePython + "\n" + edgeOperationPython + "\n" + edgeHostPython
	harness := `
from types import SimpleNamespace
import tempfile

side = "100.64.0.25"
peer = "100.64.0.26"
props = {"address":peer+":15555", "role":"sender"}
def verify_boot_route(address):
    assert address == peer
    return {"prefsrc":side, "dev":"tun1"}

pwd=SimpleNamespace(getpwnam=lambda name: SimpleNamespace(pw_uid=700))
def trusted(path, directory):
    assert directory and path.is_dir()
def local_value(path, limit):
    assert path == STATE/"edge/generations/2/authority/gateway/gateway.json"
    return json.dumps(props)
def inspect_command(*argv):
    global active
    if argv[0]=="iptables-save":
        assert argv[1:]==("-c","-t","nat") and active
        marker=active[active.index("--comment")+1]
        return "["+str(packets)+":60] -A OUTPUT -m comment --comment "+marker+" -j RETURN\n"
    assert argv[:5]==("iptables","--wait","4","-t","nat")
    op,chain=argv[5:7]
    assert chain=="OUTPUT"
    if op=="-S":
        return owner
    if op=="-I":
        assert not active and argv[7]=="1"
        active=argv[8:]
        assert active[:14]==("-o","tun1","-s",side,"-d",peer,"-p","tcp","--dport","15555","-m","owner","--uid-owner","700")
        assert active[-2:]==("-j","RETURN") and "--datestop" in active
        end=active[active.index("--datestop")+1]
        import calendar
        assert 120 < calendar.timegm(time.strptime(end,"%Y-%m-%dT%H:%M:%S"))-time.time() <= 150
        return
    assert argv[7:]==active and op in ("-C","-D")
    if op=="-D":
        active=None

with tempfile.TemporaryDirectory() as tmp:
    STATE=Path(tmp)
    (STATE/"edge/generations/2/authority/gateway").mkdir(parents=True)
    owner="-P OUTPUT ACCEPT\n-A OUTPUT -j KUBE-SERVICES\n-A OUTPUT -m addrtype --dst-type LOCAL -j CNI-HOSTPORT-DNAT"
    active=None
    for packets, fail in [(1,False),(0,False),(1,True)]:
        try:
            with private_check_path(2):
                assert active
                if fail:
                    raise TimeoutError()
        except TimeoutError:
            assert fail
        except ValueError:
            assert not packets
        else:
            assert packets and not fail
        assert active is None
    owner += "\n-A OUTPUT -j CUSTOM"
    try:
        with private_check_path(2):
            raise AssertionError("replaced an unknown host policy")
    except ValueError:
        assert active is None
    (STATE/"cluster.fenced").touch()
    with private_check_path(2):
        assert active is None
`
	cmd := exec.Command("python3", "-B", "-")
	cmd.Stdin = strings.NewReader("__name__='test'\n" + payload + "\n" + harness)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("paired route ownership or cleanup: %v\n%s", err, out)
	}
}
