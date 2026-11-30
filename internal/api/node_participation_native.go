//go:build fugue_native_control

package api

import "context"

// StartBackgroundNodeParticipation leaves participation reconciliation with
// Guardian. The legacy setting can still be present on the sealed Deployment
// template used to prepare the first native API release.
func (s *Server) StartBackgroundNodeParticipation(_ context.Context, policyFile, _, _ string) {
	if s != nil && s.log != nil && policyFile != "" {
		s.log.Print("legacy node participation configuration is disabled in the native control build")
	}
}
