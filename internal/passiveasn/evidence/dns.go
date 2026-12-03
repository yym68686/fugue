package evidence

import "fugue/internal/model"

// DNSCandidate is an allowlisted projection of an authenticated consumer and
// its expected-set member. CredentialID is a Pod reference, not a token.
type DNSCandidate struct {
	Consumer model.PlatformConsumerInstance     `json:"consumer"`
	Expected *model.PlatformExpectedConsumerSet `json:"expected"`
}
