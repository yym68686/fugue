package sshfront

import (
	"fugue/internal/testkit"
	"net/url"
	"os"
	"path/filepath"
	"testing"
)

func TestRouteURLNeverCarriesCredentials(t *testing.T) {
	address, err := sshRoutesURL(Config{APIURL: "https://control.example?token=old-secret&region=sample", EdgeToken: "current-secret", EdgeID: "edge", EdgeGroupID: "group"})
	testkit.NoErr(t, err)
	parsed, err := url.Parse(address)
	testkit.Require(t, !(err != nil || parsed.Query().Has("token") || parsed.Query().Get("edge_id") != "edge" || parsed.Query().Get("region") != "sample"), "route URL leaked a credential or lost its declared selector")
}

func TestPreferNodeScopedEdgeToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge-node.env")
	testkit.NoErr(t, os.WriteFile(path, []byte("FUGUE_EDGE_NODE_TOKEN=node-scoped\n"), 0o600))
	testkit.Equal(t, preferNodeScopedEdgeToken(path, "static"), "node-scoped", "got")
	testkit.Equal(t, preferNodeScopedEdgeToken(filepath.Join(t.TempDir(), "missing"), "static"), "static", "got")
}

func TestPreferNodeScopedEdgeTokenAcceptsLegacyAlias(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge-node.env")
	testkit.NoErr(t, os.WriteFile(path, []byte("FUGUE_EDGE_TOKEN=legacy-node\n"), 0o600))
	testkit.Equal(t, preferNodeScopedEdgeToken(path, "static"), "legacy-node", "got")
}
