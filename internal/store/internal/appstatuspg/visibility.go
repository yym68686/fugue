package appstatuspg

// VisiblePhasePredicate excludes durable deleted-phase tombstones. Callers
// can still apply legacy name-only tombstone handling to the returned rows.
const VisiblePhasePredicate = "COALESCE(lower(btrim(status_json->>'phase')), '') <> 'deleted'"
