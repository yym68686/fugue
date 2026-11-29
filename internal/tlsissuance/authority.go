package tlsissuance

// Writer identifies the delegated issuance authority recorded in PostgreSQL.
type Writer string

const (
	APIWriter    Writer = "api"
	WorkerWriter Writer = "worker"
)

// Effect identifies the lease that authorizes proof or certificate publication.
type Effect struct {
	Writer  Writer
	Attempt string
	Policy  Policy
	Domain  DomainPolicy
}
