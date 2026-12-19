package sourceimport

import (
	"gopkg.in/yaml.v3"
	"testing"
)

func TestManifestStorageReservationPresence(t *testing.T) {
	for _, tt := range []struct {
		value, want string
		bad         bool
	}{
		{"", "", false}, {`"0"`, "0", false}, {`"1024Mi"`, "1Gi", false}, {"null", "", true}, {"0", "", true}, {`""`, "", true}, {`"-1"`, "", true},
	} {
		raw := "storage_size: 1Gi\nmounts:\n  - kind: directory\n    path: /data\n"
		if tt.value != "" {
			raw += "storage_reservation: " + tt.value + "\n"
		}
		var ps fugueManifestPersistentStorage
		if err := yaml.Unmarshal([]byte(raw), &ps); err != nil {
			t.Fatal(err)
		}
		got, _, err := resolveFugueManifestPersistentStorage(&ps)
		if (err != nil) != tt.bad || !tt.bad && (got == nil || string(got.StorageReservation) != tt.want) {
			t.Errorf("manifest %q: %+v, %v", tt.value, got, err)
		}
	}
}
