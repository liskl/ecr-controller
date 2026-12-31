# Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You may
# not use this file except in compliance with the License. A copy of the
# License is located at
#
# 	 http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is distributed
# on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
# express or implied. See the License for the specific language governing
# permissions and limitations under the License.

"""Integration tests for ECR Registry-level Replication Configuration.
"""

import json
import pytest
import time
import logging
from typing import Dict, Optional

from acktest.resources import random_suffix_name
from acktest.aws.identity import get_region, get_account_id
from acktest.k8s import resource as k8s
from e2e import service_marker, CRD_GROUP, CRD_VERSION, load_ecr_resource
from e2e.replacement_values import REPLACEMENT_VALUES
from kubernetes.client.exceptions import ApiException
import os

RESOURCE_PLURAL = "replicationconfigurations"

TAKEOVER = {"services.k8s.aws/adoption-policy": "adopt-or-create"}
RETAIN = {"services.k8s.aws/deletion-policy": "retain"}
READ_ONLY = {"services.k8s.aws/read-only": "true"}

CREATE_WAIT_AFTER_SECONDS = 30
UPDATE_WAIT_AFTER_SECONDS = 30
DELETE_WAIT_AFTER_SECONDS = 30

def get_default_destination_region(current_region: str) -> str:
    """Get the default destination region (opposite coast) for replication.
    
    Args:
        current_region: The current AWS region
        
    Returns:
        Default destination region on the opposite coast
    """
    logging.info(f"Current region for replication: {current_region}")
    
    # Allow override via environment variable
    env_region = os.getenv('ECR_REPLICATION_DESTINATION_REGION')
    if env_region:
        logging.info(f"Using environment override destination region: {env_region}")
        if env_region == current_region:
            logging.warning(f"Environment destination region {env_region} is same as current region {current_region}, falling back to default logic")
        else:
            return env_region
    
    # Default mappings to opposite coast
    east_coast_regions = ['us-east-1', 'us-east-2']
    west_coast_regions = ['us-west-1', 'us-west-2']
    
    destination = None
    if current_region in east_coast_regions:
        destination = 'us-west-2'
    elif current_region in west_coast_regions:
        destination = 'us-east-2'
    else:
        # For other regions, default to us-east-2 to ensure different from us-west-2 default
        destination = 'us-east-2'
    
    # Safety check to ensure destination is different from source
    if destination == current_region:
        # Fallback mapping to ensure we never get the same region
        if current_region == 'us-east-2':
            destination = 'us-west-2'
        else:
            destination = 'us-east-2'
    
    logging.info(f"Selected destination region: {destination}")
    return destination

def replication_rule(prefix: str) -> dict:
    """A rule, as written in the spec, that replicates within the account."""
    return {
        "destinations": [{
            "region": get_default_destination_region(get_region()),
            "registryID": get_account_id(),
        }],
        "repositoryFilters": [{"filter": prefix, "filterType": "PREFIX_MATCH"}],
    }


def active_prefixes(ecr_client) -> list:
    """The filters of the rules in the registry, which identify who wrote them."""
    rules = ecr_client.describe_registry()["replicationConfiguration"]["rules"]
    return [f["filter"] for rule in rules for f in rule.get("repositoryFilters", [])]


def wait_for_prefixes(ecr_client, expected: list, timeout: int = 90):
    deadline = time.time() + timeout
    while (actual := active_prefixes(ecr_client)) != expected:
        assert time.time() < deadline, f"Expected rules for {expected}, registry has {actual}"
        time.sleep(3)


def wait_for_condition(ref, condition: str, status: str = "True"):
    assert k8s.wait_on_condition(ref, condition, status, wait_periods=30, period_length=3), \
        f"{ref.name} never reached {condition}={status}: {k8s.get_resource(ref)}"


def wait_for_rejection(ref, reason: str, timeout: int = 90):
    """Waits until the resource has looked at the registry and says why it can't have it."""
    deadline = time.time() + timeout
    while True:
        synced = k8s.get_resource_condition(ref, "ACK.ResourceSynced") or {}
        if synced.get("status") == "False" and reason in synced.get("message", ""):
            return
        assert time.time() < deadline, \
            f"{ref.name} was never rejected with '{reason}': {k8s.get_resource(ref)}"
        time.sleep(3)


def put_rule(ecr_client, prefix: str) -> dict:
    """Writes a rule without the controller, and returns it as written in a spec."""
    rule = replication_rule(prefix)
    ecr_client.put_replication_configuration(replicationConfiguration={"rules": [{
        "destinations": [
            {"region": d["region"], "registryId": d["registryID"]} for d in rule["destinations"]
        ],
        "repositoryFilters": rule["repositoryFilters"],
    }]})
    return rule


def delete_cr(ref):
    _, deleted = k8s.delete_custom_resource(ref, wait_periods=6, period_length=5)
    assert deleted, f"{ref.name} was not removed from Kubernetes"


@pytest.fixture
def make_cr():
    """Creates ReplicationConfigurations, and removes the ones a test leaves behind."""
    refs = []

    def _make(name: str, rules: list, annotations: dict = None):
        name = random_suffix_name(name, 32)
        ref = k8s.CustomResourceReference(
            CRD_GROUP, CRD_VERSION, RESOURCE_PLURAL, name, namespace="default",
        )
        k8s.create_custom_resource(ref, {
            "apiVersion": f"{CRD_GROUP}/{CRD_VERSION}",
            "kind": "ReplicationConfiguration",
            "metadata": {"name": name, "annotations": annotations or {}},
            "spec": {} if rules is None else {"rules": rules},
        })
        refs.append(ref)
        assert k8s.wait_resource_consumed_by_controller(ref) is not None
        return ref

    yield _make
    for ref in refs:
        if k8s.get_resource_exists(ref):
            k8s.delete_custom_resource(ref, wait_periods=6, period_length=5)


@pytest.fixture
def broken_cr(make_cr):
    """A resource that has its finalizer, but whose create fails before it gets to AWS."""
    rule = replication_rule("broken-")
    del rule["destinations"][0]["registryID"]
    ref = make_cr("replication-broken", [rule])
    wait_for_condition(ref, "ACK.Recoverable")
    assert k8s.get_resource(ref)["metadata"]["finalizers"]
    return ref


def recreate_from_export(ref, exported: dict):
    """Creates a deleted resource again from its YAML, like kubectl does.

    That keeps the finalizer and the annotations, and drops the status.
    """
    assert exported["metadata"]["finalizers"]
    del exported["metadata"]["resourceVersion"]
    k8s.create_custom_resource(ref, exported)


def wait_for_ownership(ref):
    wait_for_condition(ref, "ACK.ResourceSynced")
    assert k8s.get_resource(ref)["status"]["registryID"] == get_account_id()


def adoption_annotations(registry_id: str) -> dict:
    return {
        "services.k8s.aws/adoption-policy": "adopt",
        "services.k8s.aws/adoption-fields": json.dumps({"registryID": registry_id}),
    }


@service_marker
@pytest.mark.usefixtures("exclusive_registry")
class TestReplicationConfiguration:

    def clear_registry_replication_configuration(self, ecr_client):
        """Clear the registry replication configuration to ensure clean test state."""
        try:
            # Clear replication configuration by setting empty rules
            ecr_client.put_replication_configuration(
                replicationConfiguration={'rules': []}
            )
            logging.info("Cleared registry replication configuration")
        except Exception as e:
            logging.warning(f"Failed to clear replication configuration: {e}")

    def create_replication_resource(self, resource_name: str):
        """Create a replication configuration resource with given name."""
        resource_ref = k8s.CustomResourceReference(
            CRD_GROUP, CRD_VERSION, RESOURCE_PLURAL,
            resource_name, namespace="default",
        )

        # Create the resource
        registry_id = get_account_id()
        current_region = get_region()
        repository_prefix = "test-repo"
        destination_region = get_default_destination_region(current_region)

        logging.info(f"Creating replication resource: {resource_name}")

        replacements = REPLACEMENT_VALUES.copy()
        replacements["REPLICATION_CONFIG_NAME"] = resource_name
        replacements["REGISTRY_ID"] = registry_id
        replacements["REPOSITORY_PREFIX"] = repository_prefix
        replacements["DESTINATION_REGION"] = destination_region

        resource_data = load_ecr_resource(
            "replication_configuration",
            additional_replacements=replacements,
        )

        k8s.create_custom_resource(resource_ref, resource_data)
        cr = k8s.wait_resource_consumed_by_controller(resource_ref)
        assert cr is not None

        # Wait for resource to be synced (not in terminal condition)
        def wait_for_synced():
            current_cr = k8s.get_resource(resource_ref)
            if current_cr is None:
                return False
            status = current_cr.get('status', {})
            conditions = status.get('conditions', [])

            # Check for terminal condition
            for condition in conditions:
                if condition.get('type') == 'ACK.Terminal' and condition.get('status') == 'True':
                    logging.error(f"Resource in terminal condition: {condition.get('message', 'Unknown error')}")
                    return False
                if condition.get('type') == 'ACK.ResourceSynced' and condition.get('status') == 'True':
                    return True
            return False

        # Wait up to 60 seconds for resource to be synced
        for i in range(12):
            if wait_for_synced():
                break
            time.sleep(5)
            logging.info(f"Waiting for resource sync... attempt {i+1}/12")
        else:
            current_cr = k8s.get_resource(resource_ref)
            logging.error(f"Resource failed to sync after 60 seconds. Status: {current_cr.get('status', {}) if current_cr else 'Resource not found'}")
            raise Exception("Resource failed to sync - may be in terminal condition")

        # Wait for AWS propagation
        time.sleep(CREATE_WAIT_AFTER_SECONDS)
        logging.info(f"Successfully created replication resource: {resource_name}")

        return resource_ref

    def get_registry_replication_configuration(self, ecr_client) -> Optional[dict]:
        """Get the current replication configuration for the registry."""
        try:
            resp = ecr_client.describe_registry()
            return resp.get('replicationConfiguration', None)
        except Exception as e:
            logging.error(f"Failed to get replication configuration: {e}")
            return None

    def delete_and_verify_replication_removed(self, ecr_client, resource_ref):
        """Delete the resource and check the controller itself emptied the registry.

        Call this before any direct cleanup through the ECR API, which would hide
        a controller that leaves replication running.
        """
        _, deleted = k8s.delete_custom_resource(resource_ref)
        assert deleted, "ReplicationConfiguration was not removed from Kubernetes"
        time.sleep(DELETE_WAIT_AFTER_SECONDS)

        config = ecr_client.describe_registry()["replicationConfiguration"]
        assert config["rules"] == [], f"Replication still active after delete: {config}"

    def test_replication_configuration_complete_lifecycle(self, ecr_client):
        """Test complete lifecycle: create → update → multiple rules → delete"""
        registry_id = get_account_id()
        current_region = get_region()
        repository_prefix = "test-repo"
        destination_region = get_default_destination_region(current_region)

        # Ensure destination is different from source region
        assert destination_region != current_region, f"Destination region {destination_region} cannot be same as source region {current_region}"

        logging.info(f"Complete lifecycle test - Source region: {current_region}, Destination region: {destination_region}")

        # === CLEANUP PHASE ===
        logging.info("=== CLEANUP PHASE ===")
        self.clear_registry_replication_configuration(ecr_client)
        time.sleep(10)  # Increased wait time for AWS propagation

        # Verify AWS is clean with retry
        for attempt in range(3):
            initial_config = self.get_registry_replication_configuration(ecr_client)
            if initial_config is None or len(initial_config.get('rules', [])) == 0:
                break
            logging.warning(f"AWS cleanup not complete on attempt {attempt + 1}, retrying...")
            self.clear_registry_replication_configuration(ecr_client)
            time.sleep(5)
        else:
            raise Exception("Failed to clean AWS state after 3 attempts")

        logging.info("✓ AWS state cleaned successfully")

        # === CREATE PHASE ===
        logging.info("=== CREATE PHASE ===")
        resource_name = random_suffix_name("replication-lifecycle", 24)
        resource_ref = self.create_replication_resource(resource_name)

        # Verify creation in AWS
        replication_config = self.get_registry_replication_configuration(ecr_client)
        assert replication_config is not None
        assert 'rules' in replication_config
        assert len(replication_config['rules']) > 0

        # Find our rule
        found_rule = False
        for rule in replication_config['rules']:
            if 'repositoryFilters' in rule:
                for filter_item in rule['repositoryFilters']:
                    if (filter_item.get('filter') == repository_prefix and
                        filter_item.get('filterType') == 'PREFIX_MATCH'):
                        found_rule = True
                        dest = rule['destinations'][0]
                        assert dest['region'] == destination_region
                        assert dest['registryId'] == registry_id
                        break
        assert found_rule, "Replication rule not found after creation"
        logging.info("✓ CREATE phase completed successfully")

        # === UPDATE PHASE ===
        logging.info("=== UPDATE PHASE ===")
        # Get a different region for update
        region_alternatives = {
            'us-west-2': 'us-east-1',
            'us-west-1': 'us-east-1',
            'us-east-2': 'us-west-1',
            'us-east-1': 'us-west-1'
        }
        updated_region = region_alternatives.get(current_region, 'us-east-1')
        if updated_region == destination_region:
            updated_region = 'us-west-1' if destination_region != 'us-west-1' else 'us-east-1'

        assert updated_region != current_region, f"Updated region {updated_region} cannot be same as source region {current_region}"
        assert updated_region != destination_region, f"Updated region {updated_region} should be different from initial destination {destination_region}"
        logging.info(f"Updating destination from {destination_region} to {updated_region}")

        # Update replication configuration using patch
        updates = {
            "spec": {
                "rules": [{
                    "destinations": [{
                        "region": updated_region,
                        "registryID": registry_id
                    }],
                    "repositoryFilters": [{
                        "filter": repository_prefix,
                        "filterType": "PREFIX_MATCH"
                    }]
                }]
            }
        }
        k8s.patch_custom_resource(resource_ref, updates)
        logging.info(f"Applied patch to change destination from {destination_region} to {updated_region}")

        # Wait for update to propagate
        time.sleep(UPDATE_WAIT_AFTER_SECONDS)
        logging.info(f"Waited {UPDATE_WAIT_AFTER_SECONDS} seconds for update to propagate")

        # Verify update
        replication_config = self.get_registry_replication_configuration(ecr_client)
        assert replication_config is not None

        logging.info(f"After update - AWS returned {len(replication_config.get('rules', []))} rules")

        found_updated_rule = False
        for i, rule in enumerate(replication_config['rules']):
            logging.info(f"Rule {i}: {rule}")
            if 'repositoryFilters' in rule:
                for j, filter_item in enumerate(rule['repositoryFilters']):
                    logging.info(f"Filter {j}: {filter_item}")
                    if (filter_item.get('filter') == repository_prefix and
                        filter_item.get('filterType') == 'PREFIX_MATCH'):
                        found_updated_rule = True
                        actual_region = rule['destinations'][0]['region']
                        logging.info(f"Found matching rule - Expected region: {updated_region}, Actual region: {actual_region}")
                        assert actual_region == updated_region, f"Expected region {updated_region}, but got {actual_region}. Update may not have been processed by controller."
                        assert rule['destinations'][0]['registryId'] == registry_id
                        break
        assert found_updated_rule, "Updated replication rule not found"
        logging.info("✓ UPDATE phase completed successfully")

        # Clean up the single resource
        self.delete_and_verify_replication_removed(ecr_client, resource_ref)

        # === MULTIPLE RULES PHASE ===
        logging.info("=== MULTIPLE RULES PHASE ===")
        # Clear registry for clean multiple rules test
        self.clear_registry_replication_configuration(ecr_client)
        time.sleep(5)

        # Test multiple rules with different regions
        multi_resource_name = random_suffix_name("replication-multi", 24)
        destination_region1 = get_default_destination_region(current_region)
        destination_region2 = region_alternatives.get(current_region, 'us-east-1')
        if destination_region2 == destination_region1:
            destination_region2 = 'us-west-1' if destination_region1 != 'us-west-1' else 'us-east-1'

        assert destination_region1 != current_region
        assert destination_region2 != current_region

        logging.info(f"Multiple rules test - Destination1: {destination_region1}, Destination2: {destination_region2}")

        # Create resource with multiple rules
        resource_data = {
            "apiVersion": f"{CRD_GROUP}/{CRD_VERSION}",
            "kind": "ReplicationConfiguration",
            "metadata": {"name": multi_resource_name},
            "spec": {
                "rules": [
                    {
                        "destinations": [
                            {"region": destination_region1, "registryID": registry_id}
                        ],
                        "repositoryFilters": [
                            {"filter": "prod-", "filterType": "PREFIX_MATCH"}
                        ]
                    },
                    {
                        "destinations": [
                            {"region": destination_region2, "registryID": registry_id}
                        ],
                        "repositoryFilters": [
                            {"filter": "test-", "filterType": "PREFIX_MATCH"}
                        ]
                    }
                ]
            }
        }

        multi_ref = k8s.CustomResourceReference(
            CRD_GROUP, CRD_VERSION, RESOURCE_PLURAL,
            multi_resource_name, namespace="default",
        )
        k8s.create_custom_resource(multi_ref, resource_data)
        cr = k8s.wait_resource_consumed_by_controller(multi_ref)
        assert cr is not None
        time.sleep(CREATE_WAIT_AFTER_SECONDS)

        # Verify both rules
        replication_config = self.get_registry_replication_configuration(ecr_client)
        assert replication_config is not None
        assert 'rules' in replication_config

        rules = replication_config['rules']
        assert len(rules) >= 2, f"Expected at least 2 rules, got {len(rules)}"

        found_prod_rule = False
        found_test_rule = False

        for rule in rules:
            if 'repositoryFilters' in rule:
                for filter_item in rule['repositoryFilters']:
                    if filter_item.get('filter') == 'prod-':
                        found_prod_rule = True
                        assert rule['destinations'][0]['region'] == destination_region1
                    elif filter_item.get('filter') == 'test-':
                        found_test_rule = True
                        assert rule['destinations'][0]['region'] == destination_region2

        assert found_prod_rule, "Production replication rule not found"
        assert found_test_rule, "Test replication rule not found"
        logging.info("✓ MULTIPLE RULES phase completed successfully")

        # Clean up multiple rules resource
        self.delete_and_verify_replication_removed(ecr_client, multi_ref)

        # === FINAL CLEANUP ===
        logging.info("=== FINAL CLEANUP ===")
        self.clear_registry_replication_configuration(ecr_client)
        time.sleep(5)

        # Verify final cleanup
        final_config = self.get_registry_replication_configuration(ecr_client)
        if final_config and 'rules' in final_config:
            final_rules_count = len(final_config.get('rules', []))
            assert final_rules_count == 0, f"Expected 0 rules after cleanup, got {final_rules_count}"

        logging.info("✓ COMPLETE LIFECYCLE test finished successfully")

    @pytest.mark.parametrize("adopt", [False, True], ids=["plain", "adopting"])
    def test_second_resource_is_rejected(self, ecr_client, make_cr, adopt):
        first = make_cr("replication-first", [replication_rule("first-")])
        wait_for_condition(first, "ACK.ResourceSynced")
        assert k8s.get_resource(first)["status"]["registryID"] == get_account_id()

        annotations = adoption_annotations(get_account_id()) if adopt else None
        second = make_cr("replication-second", [replication_rule("second-")], annotations)
        wait_for_condition(second, "ACK.ResourceSynced", "False")
        assert "registryID" not in k8s.get_resource(second)["status"]
        assert active_prefixes(ecr_client) == ["first-"]

        delete_cr(second)
        assert active_prefixes(ecr_client) == ["first-"]

        delete_cr(first)
        assert active_prefixes(ecr_client) == []

    def test_owner_without_rules_still_blocks_a_second_resource(self, ecr_client, make_cr):
        first = make_cr("replication-first", [replication_rule("first-")])
        wait_for_condition(first, "ACK.ResourceSynced")
        k8s.patch_custom_resource(first, {"spec": {"rules": []}})
        wait_for_prefixes(ecr_client, [])

        second = make_cr("replication-second", [replication_rule("second-")])
        wait_for_condition(second, "ACK.ResourceSynced", "False")
        assert active_prefixes(ecr_client) == []

    def test_waiting_resources_take_over_one_at_a_time(self, ecr_client, make_cr):
        owner = make_cr("replication-owner", [replication_rule("owner-")])
        wait_for_condition(owner, "ACK.ResourceSynced")
        waiting = {
            f"{n}-": make_cr(f"replication-{n}", [replication_rule(f"{n}-")])
            for n in ("second", "third")
        }
        for ref in waiting.values():
            wait_for_rejection(ref, owner.name)
        assert active_prefixes(ecr_client) == ["owner-"]

        # Either one may be the first to notice that the owner is gone.
        delete_cr(owner)
        deadline = time.time() + 90
        while not (prefixes := active_prefixes(ecr_client)):
            assert time.time() < deadline, "Nobody took over the registry"
            time.sleep(3)
        winner = waiting.pop(prefixes[0])
        wait_for_condition(winner, "ACK.ResourceSynced")
        [(prefix, last)] = waiting.items()
        wait_for_rejection(last, winner.name)
        assert active_prefixes(ecr_client) == prefixes

        delete_cr(winner)
        wait_for_prefixes(ecr_client, [prefix])
        wait_for_condition(last, "ACK.ResourceSynced")
        delete_cr(last)
        assert active_prefixes(ecr_client) == []

    def test_adopt_or_create_replaces_existing_rules(self, ecr_client, make_cr):
        put_rule(ecr_client, "existing-")
        ref = make_cr("replication-new", [replication_rule("new-")])
        wait_for_rejection(ref, "did not apply")
        assert active_prefixes(ecr_client) == ["existing-"]

        k8s.patch_custom_resource(ref, {"metadata": {"annotations": TAKEOVER}})
        wait_for_prefixes(ecr_client, ["new-"])
        wait_for_ownership(ref)

    def test_left_behind_rules_need_the_adoption_annotation(self, ecr_client, make_cr, broken_cr):
        owner = make_cr("replication-owner", [replication_rule("owner-")], RETAIN)
        wait_for_condition(owner, "ACK.ResourceSynced")
        k8s.patch_custom_resource(broken_cr, {"spec": {"rules": [replication_rule("repaired-")]}})
        wait_for_rejection(broken_cr, owner.name)

        delete_cr(owner)
        wait_for_rejection(broken_cr, "did not apply")
        assert active_prefixes(ecr_client) == ["owner-"]

        k8s.patch_custom_resource(broken_cr, {"metadata": {"annotations": TAKEOVER}})
        wait_for_prefixes(ecr_client, ["repaired-"])
        wait_for_ownership(broken_cr)

    def test_recreated_resource_gets_its_registry_back(self, ecr_client, make_cr):
        ref = make_cr("replication-moved", [replication_rule("moved-")], RETAIN)
        wait_for_condition(ref, "ACK.ResourceSynced")
        exported = k8s.get_resource(ref)
        delete_cr(ref)
        assert active_prefixes(ecr_client) == ["moved-"]

        recreate_from_export(ref, exported)
        wait_for_ownership(ref)
        k8s.patch_custom_resource(ref, {
            "metadata": {"annotations": {"services.k8s.aws/deletion-policy": "delete"}},
        })
        delete_cr(ref)
        assert active_prefixes(ecr_client) == []

    def test_recreated_adopted_resource_writes_its_rules_again(self, ecr_client, make_cr):
        rule = put_rule(ecr_client, "adopted-")
        ref = make_cr("replication-adopted", [], adoption_annotations(get_account_id()))
        wait_for_condition(ref, "ACK.ResourceSynced")
        exported = k8s.get_resource(ref)
        delete_cr(ref)
        assert active_prefixes(ecr_client) == []

        # AWS refuses to replicate a registry to itself, and a resource whose
        # rules were not written must not become the owner.
        refused = replication_rule("adopted-")
        refused["destinations"][0]["region"] = get_region()
        exported["spec"]["rules"] = [refused]
        recreate_from_export(ref, exported)
        wait_for_condition(ref, "ACK.Recoverable")
        assert "registryID" not in k8s.get_resource(ref)["status"]

        k8s.patch_custom_resource(ref, {"spec": {"rules": [rule]}})
        wait_for_prefixes(ecr_client, ["adopted-"])
        wait_for_ownership(ref)

    def test_read_only_resources_do_not_own_the_registry(self, ecr_client, make_cr, broken_cr):
        owner = make_cr("replication-owner", [replication_rule("owner-")])
        wait_for_condition(owner, "ACK.ResourceSynced")
        k8s.patch_custom_resource(broken_cr, {
            "metadata": {"annotations": READ_ONLY},
            "spec": {"rules": [replication_rule("repaired-")]},
        })
        observer = make_cr(
            "replication-observer", [], {**adoption_annotations(get_account_id()), **READ_ONLY},
        )
        for ref in (broken_cr, observer):
            wait_for_condition(ref, "ACK.ResourceSynced")
            assert "registryID" not in k8s.get_resource(ref)["status"]

        k8s.patch_custom_resource(owner, {"spec": {"rules": [replication_rule("edited-")]}})
        wait_for_prefixes(ecr_client, ["edited-"])
        delete_cr(broken_cr)
        assert active_prefixes(ecr_client) == ["edited-"]
        delete_cr(owner)
        assert active_prefixes(ecr_client) == []

    def test_rename_without_interruption(self, ecr_client, make_cr):
        old = make_cr("replication-old", [replication_rule("same-")], RETAIN)
        wait_for_condition(old, "ACK.ResourceSynced")
        new = make_cr("replication-new", [replication_rule("same-")], TAKEOVER)
        wait_for_condition(new, "ACK.ResourceSynced", "False")

        delete_cr(old)
        deadline = time.time() + 90
        while k8s.get_resource_condition(new, "ACK.ResourceSynced")["status"] != "True":
            assert active_prefixes(ecr_client) == ["same-"]
            assert time.time() < deadline, k8s.get_resource(new)
            time.sleep(2)

        delete_cr(new)
        assert active_prefixes(ecr_client) == []

    def test_resource_that_never_applied_leaves_others_alone(self, ecr_client, make_cr, broken_cr):
        valid = make_cr("replication-valid", [replication_rule("valid-")])
        wait_for_condition(valid, "ACK.ResourceSynced")

        # Repairing the resource must not let it take the registry over either.
        k8s.patch_custom_resource(broken_cr, {"spec": {"rules": [replication_rule("repaired-")]}})
        wait_for_condition(broken_cr, "ACK.ResourceSynced", "False")
        assert active_prefixes(ecr_client) == ["valid-"]

        delete_cr(broken_cr)
        assert active_prefixes(ecr_client) == ["valid-"]

    def test_adopted_resource_restores_emptied_rules(self, ecr_client, make_cr):
        rule = put_rule(ecr_client, "existing-")
        adopted = make_cr("replication-adopted", [], adoption_annotations(get_account_id()))
        wait_for_condition(adopted, "ACK.ResourceSynced")
        cr = k8s.get_resource(adopted)
        assert cr["spec"]["rules"] == [rule]
        assert cr["status"]["registryID"] == get_account_id()

        ecr_client.put_replication_configuration(replicationConfiguration={"rules": []})
        k8s.patch_custom_resource(adopted, {"spec": {"rules": [replication_rule("edited-")]}})
        wait_for_prefixes(ecr_client, ["edited-"])

        delete_cr(adopted)
        assert active_prefixes(ecr_client) == []

    @pytest.mark.parametrize("extra", [{}, READ_ONLY], ids=["managed", "read-only"])
    def test_adopting_another_accounts_registry_is_rejected(self, make_cr, extra):
        ref = make_cr("replication-foreign", [], {**adoption_annotations("000000000000"), **extra})
        wait_for_condition(ref, "ACK.Terminal")

    def test_rules_are_required(self, make_cr):
        with pytest.raises(ApiException) as err:
            make_cr("replication-no-rules", None)
        assert err.value.status == 422
