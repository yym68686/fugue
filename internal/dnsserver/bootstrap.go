package dnsserver

import (
	"errors"
	"fugue/internal/controlbootstrap"
	"net/http"
)

// ConfigureBootstrap is called before Run. All zones, including zones
// discovered after startup, share the authenticated control connection.
func (s *Service) ConfigureBootstrap(ip, ca string) error {
	if ip == "" && ca == "" {
		return nil
	}
	tr, err := controlbootstrap.Transport(s.Config.APIURL, ip, ca, s.Config.HTTPTimeout)
	if err != nil {
		return err
	}
	c := &http.Client{Timeout: s.HTTPClient.Timeout, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error {
		return errors.New("DNS control redirect refused")
	}}
	s.bootstrapClient = c
	s.HTTPClient = c
	for _, child := range s.childZoneServices() {
		child.HTTPClient = c
		child.bootstrapClient = c
	}
	return nil
}
