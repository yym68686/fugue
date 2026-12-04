"""Render the exact worker image admission for a read-only comparison release."""

from copy import deepcopy
import json

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import prepare_passive_asn_comparison_issuer as comparison
from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import matches


SUFFIX = issuer.WORKER_V2_BINDINGS + "-compare-"


def render(previous, worker_release, backends, *, name, image):
    """Add one immutable binding without changing peers or data authority.

    The caller must verify the predecessor, the OCI artifact and the release
    that will consume it. The old enrolled image stays admissible for rollback.
    """
    release = gate.load_declaration(worker_release)
    incumbent = release["worker"]["image"]
    if (not isinstance(name, str) or not DNS_NAME.fullmatch(name) or not name.startswith(SUFFIX)
            or len(name) == len(SUFFIX) or not matches(image, gate.IMAGE)
            or image in (incumbent, release["rollback"]["image"])):
        raise ProvisionError("comparison admission requires a distinct exact Worker image and binding")
    if type(backends) not in (list, tuple) or not 2 <= len(backends) <= 62:
        raise ProvisionError("comparison admission requires a reviewed diagnostic backend inventory")
    for binding, selector in backends:
        comparison.valid_backend(binding, selector, issuer.NAMESPACE)
    if len({binding["name"] for binding, _ in backends}) != len(backends):
        raise ProvisionError("comparison admission has duplicate backend identities")

    updated = deepcopy(previous)
    resources = comparison.resource_index(updated)
    if len(resources) != len(updated["items"]) or ("ConfigMap", name) in resources:
        raise ProvisionError("comparison admission requires a fresh immutable binding name")
    prior_name = comparison.mounted_binding(updated)
    prior = resources["ConfigMap", prior_name]
    binding_json = prior.get("data", {})
    if (prior_name == issuer.WORKER_V2_BINDINGS or not prior_name.startswith(issuer.WORKER_V2_BINDINGS + "-")
            or prior_name.startswith(SUFFIX) or prior.get("immutable") is not True or prior.get("binaryData")
            or binding_json.keys() != {"bindings.json"}):
        raise ProvisionError("comparison must start from the exact backend-admission binding")
    expected = issuer.binding_map(release)
    expected["bindings"].extend(binding for binding, _ in sorted(backends, key=lambda entry: entry[0]["name"]))
    if json.loads(binding_json["bindings.json"]) != expected:
        raise ProvisionError("comparison binding predecessor does not match the enrolled Worker and backend fleet")

    document = deepcopy(expected)
    document["bindings"][0].update(image=image, rollbackImage=incumbent)
    forward = deepcopy(prior)
    forward["metadata"]["name"] = name
    forward["data"]["bindings.json"] = json.dumps(document, separators=(",", ":"), sort_keys=True)
    updated["items"].append(forward)
    updated["items"].sort(key=lambda obj: (obj["apiVersion"], obj["kind"], obj["metadata"].get("namespace", ""),
                                          obj["metadata"]["name"]))
    deployment = resources["Deployment", issuer.WORKLOAD]
    volumes = deployment["spec"]["template"]["spec"]["volumes"]
    next(volume for volume in volumes if volume["name"] == "bindings")["configMap"]["name"] = name
    return updated
