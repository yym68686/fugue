package workspacetransfer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"fugue/internal/model"
)

func ManifestDigest(manifest model.DataManifest) string {
	manifest = model.NormalizeDataManifest(manifest)
	raw, _ := json.Marshal(manifest.Entries)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func ManifestAssetCount(manifest model.DataManifest) int {
	seen := map[string]struct{}{}
	for _, entry := range manifest.Entries {
		if strings.TrimSpace(entry.AssetName) != "" {
			seen[entry.AssetName] = struct{}{}
		}
	}
	return len(seen)
}

func ScanSnapshot(scanner Scanner) (model.DataSnapshot, error) {
	var snapshot model.DataSnapshot
	var manifestRaw []byte
	if err := scanner.Scan(&snapshot.ID, &snapshot.TenantID, &snapshot.ProjectID, &snapshot.WorkspaceID, &snapshot.Version, &snapshot.Message, &snapshot.ManifestDigest, &manifestRaw, &snapshot.AssetCount, &snapshot.FileCount, &snapshot.TotalBytes, &snapshot.CreatedBy, &snapshot.CreatedAt, &snapshot.DeletedAt); err != nil {
		return model.DataSnapshot{}, mapDBErr(err)
	}
	manifest, err := decodeJSONValue[model.DataManifest](manifestRaw)
	if err != nil {
		return model.DataSnapshot{}, err
	}
	snapshot.Manifest = model.NormalizeDataManifest(manifest)
	return snapshot, nil
}
