"""Execute a bounded read-only comparison and revoke both temporary grants."""

import time

from scripts import verify_passive_asn_comparison as verify
from scripts.passive_asn_comparison_access import comparison_access_sql
from scripts.provision_observation_worker_database import ProvisionError


class TrialCustody:
    """Close the durable journal and revoke only its temporary read grants."""

    def __init__(self, provision, inventory, journal):
        self.provision = provision
        self.inventory = inventory
        self.journal = journal

    def database(self):
        self.inventory.cluster()
        primary = self.provision.find_primary()
        secret = self.provision.get("secret", self.provision.config["secret"])
        secret_uid, _ = self.provision.credential(secret)
        if self.provision.find_primary() != primary:
            raise ProvisionError("Passive ASN primary changed before the capability transaction")
        return primary, secret_uid

    def acl(self, primary, secret_uid, journal_uid, *, enabled):
        self.provision.sql(primary[0], comparison_access_sql(self.provision, secret_uid, journal_uid, enabled=enabled))
        if self.provision.find_primary() != primary:
            raise ProvisionError("Passive ASN primary changed after the capability transaction")
        return verify.observe_access(self.provision, primary, enabled=enabled)

    def compensate(self, closed):
        """Can be retried after failover on the same bound cluster and login."""
        record, custody = closed
        if custody["phase"] != "closed":
            raise ProvisionError("Passive ASN trial must be closed before revocation")
        secret_uid, journal_uid = record["secretUID"], custody["uid"]
        failures = []
        try:
            primary, current_secret = self.database()
            if current_secret != secret_uid:
                raise ProvisionError("Passive ASN database login incarnation changed")
            # Even if no response (or no request) was seen, close this exact
            # UID in SQL so an already-sent grant cannot reopen the reader.
            self.acl(primary, secret_uid, journal_uid, enabled=False)
        except (KeyError, OSError, TypeError, ValueError, ProvisionError):
            failures.append("database reads")
        try:
            self.inventory.compensate(journal_uid)
        except (KeyError, OSError, TypeError, ValueError, ProvisionError):
            failures.append("Kubernetes reads")
        if failures:
            raise ProvisionError("Passive ASN trial revocation is unproven for " + " and ".join(failures))

    def recover(self):
        """Revoke an abandoned attempt before allowing any later attempt."""
        expected = self.journal.current()
        if expected is None:
            return False
        closed = self.journal.close(expected)
        self.compensate(closed)
        self.journal.clear(closed)
        return True


class ComparisonTrial(TrialCustody):
    """The declarative release supplies independently verified live inputs.

    `prove_standby` pins the admitted Worker, exact rollback image, usable
    credential and current serving fleet while data access is denied.
    `worker_identity` re-observes the same Worker processes and rollback.
    `observe_match` must check that exact Worker and the independently
    admitted serving backends for a comparison started after the acknowledged
    SQL grant. Neither callable is allowed to publish production state.
    """

    def __init__(self, provision, inventory, *, prove_standby, worker_identity, observe_match, journal, clock=time.time):
        super().__init__(provision, inventory, journal)
        self.prove_standby = prove_standby
        self.worker_identity = worker_identity
        self.observe_match = observe_match
        self.clock = clock

    def run(self):
        primary, secret_uid = self.database()
        self.inventory.verify(enabled=False)
        verify.observe_access(self.provision, primary, enabled=False)
        expected_worker = self.prove_standby()
        if expected_worker is None or self.worker_identity() != expected_worker or self.database() != (primary, secret_uid):
            raise ProvisionError("Passive ASN trial standby identity changed before granting access")

        expected = self.journal.arm(secret_uid)
        _, custody = expected
        try:
            # Install RBAC first. The Worker still cannot retrieve its bounded
            # comparison input until the separately fenced SQL grant executes.
            require_open = lambda: self.journal.require_open(expected)
            self.inventory.grant(custody["uid"], require_open)
            if self.worker_identity() != expected_worker or self.database() != (primary, secret_uid):
                raise ProvisionError("Passive ASN trial identity changed before granting database access")
            # A lost SQL response cannot distinguish rollback from commit.
            require_open()
            if self.acl(primary, secret_uid, custody["uid"], enabled=True) != "api":
                raise ProvisionError("Passive ASN trial changed API custody")
            # Metrics have Unix-second resolution. Require a start in a
            # strictly later second so a prior trial's still-fresh result
            # cannot satisfy this grant.
            granted_second = int(self.clock())
            result = self.observe_match(granted_second)
            if (result.get("owner") != "api" or result.get("classification") != "matched"
                    or result.get("dnsDecisionParity") != "not_checked"
                    or type(result.get("collectionStartedAt")) is not int
                    or not granted_second < result["collectionStartedAt"] <= int(self.clock())
                    or self.worker_identity() != expected_worker or self.database() != (primary, secret_uid)):
                raise ProvisionError("Passive ASN trial did not prove classification under stable API custody")
            self.inventory.verify(enabled=True, journal_uid=custody["uid"])
            require_open()
        finally:
            # Report a successful trial only after compensating both grants.
            # The caller must also arrange separate re-entrant compensation
            # for a lost Actions process; a Python finally is not crash-safe.
            closed = self.journal.close(expected)
            self.compensate(closed)
            self.journal.clear(closed)

        return {**result, "comparisonReadAccessRevoked": True, "checkpointWrite": False}
