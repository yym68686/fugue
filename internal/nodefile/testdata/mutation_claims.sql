CREATE TABLE fugue_node_file_mutation_claim (
    grant_hash BYTEA PRIMARY KEY CHECK (octet_length(grant_hash) = 32),
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX fugue_node_file_mutation_claim_expiry
    ON fugue_node_file_mutation_claim (expires_at);
