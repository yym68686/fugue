package model

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// CustomDomainTargetLabel is the stable DNS identity of a tenant's application.
func CustomDomainTargetLabel(tenantID, appID string) string {
	appID = strings.TrimSpace(strings.ToLower(appID))
	tenantID = strings.TrimSpace(strings.ToLower(tenantID))
	if appID == "" || tenantID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(tenantID + ":" + appID))
	return "d-" + hex.EncodeToString(sum[:10])
}
