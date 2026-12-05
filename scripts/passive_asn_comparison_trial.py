"""Execute a bounded read-only comparison and revoke both temporary grants."""

import time

from scripts import verify_passive_asn_comparison as verify
from scripts.passive_asn_comparison_access import comparison_access_sql
from scripts.provision_observation_worker_database import ProvisionError


class ComparisonTrial:
    """The declarative release supplies independently verified live inputs.

    `prove_standby` pins the admitted Worker, exact rollback image, usable
    credential and current serving fleet while data access is denied.
    `worker_identity` re-observes the same Worker processes and rollback.
    `observe_match` must check that exact Worker and the independently
    admitted serving backends for a comparison started after the acknowledged
    SQL grant. Neither callable is allowed to publish production state.
    """

    def __init__(self, provision, inventory, *, prove_standby, worker_identity, observe_match, journal, clock=time.time):
        self.provision = provision
        self.inventory = inventory
        self.prove_standby = prove_standby
        self.worker_identity = worker_identity
        self.observe_match = observe_match
        self.journal = journal
        self.clock = clock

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

    def compensate(self, secret_uid, journal_uid, *, database_armed=True):
        """Can be retried after failover on the same bound cluster and login."""
        failures = []
        if database_armed:
            try:
                primary, current_secret = self.database()
                if current_secret != secret_uid:
                    raise ProvisionError("Passive ASN database login incarnation changed")
                self.acl(primary, secret_uid, journal_uid, enabled=False)
            except (KeyError, OSError, TypeError, ValueError, ProvisionError):
                failures.append("database reads")
        try:
            self.inventory.compensate()
        except (KeyError, OSError, TypeError, ValueError, ProvisionError):
            failures.append("Kubernetes reads")
        if failures:
            raise ProvisionError("Passive ASN trial revocation is unproven for " + " and ".join(failures))

    def recover(self, prove_stopped):
        """Revoke an abandoned attempt before allowing any later attempt."""
        expected = self.journal.current()
        if expected is None:
            return False
        record, custody = expected
        if prove_stopped(record["runAttempt"]) is not True:
            raise ProvisionError("Passive ASN trial executor and outstanding requests are not proven stopped")
        self.journal.require_current(expected)
        # Neither absence of a response nor an early crash proves that the
        # database grant failed. Always compensate it after losing the runner.
        self.compensate(record["secretUID"], custody["uid"])
        self.journal.clear(expected)
        return True

    def run(self):
        primary, secret_uid = self.database()
        self.inventory.verify(enabled=False)
        verify.observe_access(self.provision, primary, enabled=False)
        expected_worker = self.prove_standby()
        if expected_worker is None or self.worker_identity() != expected_worker or self.database() != (primary, secret_uid):
            raise ProvisionError("Passive ASN trial standby identity changed before granting access")

        expected = self.journal.arm(secret_uid)
        _, custody = expected
        database_armed = False
        unacknowledged_grant = None
        try:
            # Install RBAC first. The Worker still cannot retrieve its bounded
            # comparison input until the separately fenced SQL grant executes.
            self.journal.require_current(expected)
            unacknowledged_grant = "Kubernetes"
            self.inventory.grant()
            unacknowledged_grant = None
            if self.worker_identity() != expected_worker or self.database() != (primary, secret_uid):
                raise ProvisionError("Passive ASN trial identity changed before granting database access")
            # A lost SQL response cannot distinguish rollback from commit.
            self.journal.require_current(expected)
            database_armed = True
            unacknowledged_grant = "database"
            if self.acl(primary, secret_uid, custody["uid"], enabled=True) != "api":
                raise ProvisionError("Passive ASN trial changed API custody")
            unacknowledged_grant = None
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
            self.inventory.verify(enabled=True)
        finally:
            # Report a successful trial only after compensating both grants.
            # The caller must also arrange separate re-entrant compensation
            # for a lost Actions process; a Python finally is not crash-safe.
            self.journal.require_current(expected)
            self.compensate(secret_uid, custody["uid"], database_armed=database_armed)
            # A successful immediate cleanup cannot rule out a grant that the
            # server is still processing. Keep the exact run and credential
            # in custody until recover() can prove those requests stopped.
            if unacknowledged_grant is not None:
                raise ProvisionError(f"Passive ASN {unacknowledged_grant} grant is unconfirmed; trial journal retained for recovery") from None
            self.journal.clear(expected)

        return {**result, "comparisonReadAccessRevoked": True, "checkpointWrite": False}
