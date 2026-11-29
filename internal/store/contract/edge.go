package contract

// NodeUpdaterEdgeToken limits a node updater to a dynamic node's identity and
// registration metadata. Its observation fences a concurrent identity change.
type NodeUpdaterEdgeToken struct {
	EdgeID              string
	GroupID             string
	Region              string
	Country             string
	PublicIPv4          string
	PublicIPv6          string
	Existing            bool
	ObservedTokenPrefix string
}
