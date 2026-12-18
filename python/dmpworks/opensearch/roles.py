import logging
import re

from opensearchpy import OpenSearch

from dmpworks.constants import OPENSEARCH_DMPS_INDEX_NAME, OPENSEARCH_WORKS_INDEX_NAME

log = logging.getLogger(__name__)

AWS_BATCH_ROLE = "aws_batch"
APOLLO_SERVER_ROLE = "apollo_server"
BUILTIN_ADMIN_ROLES = ("all_access", "security_manager")

# Cluster-level read actions a works-reader client needs for multi-search and scroll.
WORKS_READER_CLUSTER_PERMISSIONS = (
    "indices:data/read/msearch",
    "indices:data/read/scroll",
    "indices:data/read/scroll/clear",
)

# Roles that setup_works_reader_role must never overwrite: OpenSearch's built-in admin roles and the roles
# managed by the other setup functions in this module.
RESERVED_ROLE_NAMES = frozenset({*BUILTIN_ADMIN_ROLES, AWS_BATCH_ROLE, APOLLO_SERVER_ROLE})


def upsert_role(*, client: OpenSearch, role_name: str, role_body: dict) -> None:
    """Create or replace an OpenSearch security role.

    Args:
        client: The OpenSearch client.
        role_name: The name of the role to create or replace.
        role_body: The role definition body.
    """
    log.info(f"Upserting role: {role_name}")
    response = client.transport.perform_request(
        "PUT",
        f"/_plugins/_security/api/roles/{role_name}",
        body=role_body,
    )
    log.info(f"Upserted role {role_name}: {response}")


def upsert_role_mapping(*, client: OpenSearch, role_name: str, backend_roles: list[str]) -> None:
    """Create or replace an OpenSearch security role mapping.

    Replaces the entire mapping — any previously configured backend roles are dropped.

    Args:
        client: The OpenSearch client.
        role_name: The name of the role to map.
        backend_roles: The list of backend role ARNs to map to the role.
    """
    log.info(f"Upserting role mapping: {role_name} -> {backend_roles}")
    response = client.transport.perform_request(
        "PUT",
        f"/_plugins/_security/api/rolesmapping/{role_name}",
        body={"backend_roles": backend_roles},
    )
    log.info(f"Upserted role mapping {role_name}: {response}")


def setup_aws_batch_role(
    *,
    client: OpenSearch,
    backend_roles: list[str],
    dmps_index: str = OPENSEARCH_DMPS_INDEX_NAME,
    works_index: str = OPENSEARCH_WORKS_INDEX_NAME,
) -> None:
    """Create or replace the aws_batch role and its backend role mapping.

    The aws_batch role grants AWS Batch jobs permission to perform bulk writes,
    scrolls, and multi-searches, plus full CRUD and index admin on the DMPs and
    works indexes.

    Args:
        client: The OpenSearch client.
        backend_roles: Backend role ARNs to map to aws_batch (e.g. the Batch job role ARN).
        dmps_index: Name of the DMPs index.
        works_index: Name of the works index.
    """
    role_body = {
        "cluster_permissions": [
            "indices:data/write/bulk",
            "indices:data/read/scroll/clear",
            "indices:data/read/scroll",
            "indices:data/read/msearch",
        ],
        "index_permissions": [
            {
                "index_patterns": [dmps_index, works_index],
                "allowed_actions": [
                    "crud",
                    "create_index",
                    "indices:admin/refresh*",
                    "indices:admin/settings/update",
                    "indices:monitor/settings/get",
                ],
            }
        ],
    }
    upsert_role(client=client, role_name=AWS_BATCH_ROLE, role_body=role_body)
    upsert_role_mapping(client=client, role_name=AWS_BATCH_ROLE, backend_roles=backend_roles)


def setup_apollo_server_role(
    *,
    client: OpenSearch,
    backend_roles: list[str],
    works_index: str = OPENSEARCH_WORKS_INDEX_NAME,
) -> None:
    """Create or replace the apollo_server role and its backend role mapping.

    The apollo_server role grants Apollo server read-only access to the works index.

    Args:
        client: The OpenSearch client.
        backend_roles: Backend role ARNs to map to apollo_server (e.g. the ECS Task Role ARN).
        works_index: Name of the works index.
    """
    _setup_works_read_role(
        client=client, role_name=APOLLO_SERVER_ROLE, backend_roles=backend_roles, works_index=works_index
    )


def setup_works_reader_role(
    *,
    client: OpenSearch,
    role_name: str,
    backend_roles: list[str],
    works_index: str = OPENSEARCH_WORKS_INDEX_NAME,
) -> None:
    """Create or replace a read-only works index role for one client service, and its backend role mapping.

    The role can search, multi-search and scroll the works index.

    Args:
        client: The OpenSearch client.
        role_name: Name of the role to create or replace (e.g. fairstation_matching).
        backend_roles: Backend role ARNs to map to the role (e.g. the client's ECS Task Role ARN).
        works_index: Name of the works index.

    Raises:
        ValueError: If role_name is not lowercase letters, digits, _ and -, or is a built-in admin role or a role
            managed by another setup function.
    """
    if not re.fullmatch(r"[a-z0-9_-]+", role_name):
        raise ValueError(f"invalid role name {role_name!r}: use lowercase letters, digits, _ and -")
    if role_name in RESERVED_ROLE_NAMES:
        raise ValueError(f"{role_name} is a reserved role name: choose a name for the client service")
    _setup_works_read_role(
        client=client,
        role_name=role_name,
        backend_roles=backend_roles,
        works_index=works_index,
        cluster_permissions=WORKS_READER_CLUSTER_PERMISSIONS,
    )


def _setup_works_read_role(
    *,
    client: OpenSearch,
    role_name: str,
    backend_roles: list[str],
    works_index: str,
    cluster_permissions: tuple[str, ...] = (),
) -> None:
    """Create or replace a read-only works index role and its backend role mapping."""
    role_body = {}
    if cluster_permissions:
        role_body["cluster_permissions"] = list(cluster_permissions)
    role_body["index_permissions"] = [
        {
            "index_patterns": [works_index],
            "allowed_actions": ["read"],
        }
    ]
    upsert_role(client=client, role_name=role_name, role_body=role_body)
    upsert_role_mapping(client=client, role_name=role_name, backend_roles=backend_roles)


def setup_principal(*, client: OpenSearch, backend_roles: list[str]) -> None:
    """Map backend roles to the built-in all_access and security_manager roles.

    Used to grant the AWS SSO admin principal full access to the cluster on first setup.
    Does not create or modify the role definitions themselves — only the mappings.

    Args:
        client: The OpenSearch client.
        backend_roles: Backend role ARNs to map (e.g. the AWS Reserved SSO role ARN).
    """
    for role_name in BUILTIN_ADMIN_ROLES:
        upsert_role_mapping(client=client, role_name=role_name, backend_roles=backend_roles)
