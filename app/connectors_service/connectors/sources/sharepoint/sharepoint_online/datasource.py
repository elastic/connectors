#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import contextlib
import os
from datetime import datetime, timedelta
from functools import partial

import aiofiles
from aiofiles.os import remove
from aiofiles.tempfile import NamedTemporaryFile
from connectors_sdk.content_extraction import TIKA_SUPPORTED_FILETYPES
from connectors_sdk.source import CURSOR_SYNC_TIMESTAMP, BaseDataSource
from connectors_sdk.utils import (
    convert_to_b64,
    iso_zulu,
    nested_get_from_dict,
)

from connectors.access_control import (
    ACCESS_CONTROL,
    es_access_control_query,
)
from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.sources.sharepoint.sharepoint_online.client import (
    PermissionsMissing,
    SharepointOnlineClient,
)
from connectors.sources.sharepoint.sharepoint_online.constants import (
    ANCESTOR_LOOKUP_FAILED,
    CURSOR_SITE_DRIVE_KEY,
    DEFAULT_PARALLEL_CONNECTION_COUNT,
    EDIT_ITEM_MASK,
    EDIT_ROLE_TYPES,
    EXCLUDED_SHAREPOINT_LIST_NAMES,
    MAX_DOCUMENT_SIZE,
    SHAREPOINT_WEB_ODATA_TYPE,
    SPO_API_MAX_BATCH_SIZE,
    SPO_MAX_EXPAND_SIZE,
    TIMESTAMP_FORMAT,
    VIEW_ITEM_MASK,
    VIEW_PAGE_MASK,
    VIEW_ROLE_TYPES,
    WILDCARD,
)
from connectors.sources.sharepoint.sharepoint_online.utils import (
    DeltaLinkExpired,
    SyncCursorEmpty,
    _get_login_name,
    _is_guest_user,
    _parse_created_date_time,
    _prefix_email,
    _prefix_group,
    _prefix_site_group,
    _prefix_user,
    _prefix_user_id,
)
from connectors.sources.sharepoint.sharepoint_online.validator import (
    SharepointOnlineAdvancedRulesValidator,
)
from connectors.utils import (
    ConcurrentTasks,
    html_to_text,
    iterable_batches_generator,
    naive_utcnow,
)


def _is_page_published(version_string):
    """True when the page version is a major release (e.g. "3.0")."""
    if not version_string:
        return True

    _, _, minor = str(version_string).partition(".")

    if not minor:
        return True

    try:
        return int(minor) == 0
    except ValueError:
        # An unparsable minor version is no evidence of a published page
        return False


class SharepointOnlineDataSource(BaseDataSource):
    """Sharepoint Online"""

    name = "Sharepoint Online"
    service_type = "sharepoint_online"
    advanced_rules_enabled = True
    dls_enabled = True
    incremental_sync_enabled = True

    def __init__(self, configuration):
        super().__init__(configuration=configuration)

        self._client = None
        self.site_group_cache = {}

    def _set_internal_logger(self):
        self.client.set_logger(self._logger)

    @property
    def client(self):
        if not self._client:
            tenant_id = self.configuration["tenant_id"]
            tenant_name = self.configuration["tenant_name"]
            client_id = self.configuration["client_id"]
            auth_method = self.configuration["auth_method"]
            client_secret = self.configuration["secret_value"]
            certificate = self.configuration["certificate"]
            private_key = self.configuration["private_key"]

            if auth_method == "secret":
                self._client = SharepointOnlineClient(
                    tenant_id, tenant_name, client_id, client_secret=client_secret
                )
            elif auth_method == "certificate":
                self._client = SharepointOnlineClient(
                    tenant_id,
                    tenant_name,
                    client_id,
                    client_secret,
                    certificate=certificate,
                    private_key=private_key,
                )
            else:
                msg = f"Unexpected auth method: {auth_method}"
                raise Exception(msg)

        return self._client

    @classmethod
    def get_default_configuration(cls):
        return {
            "tenant_id": {
                "label": "Tenant ID",
                "order": 1,
                "type": "str",
            },
            "tenant_name": {  # TODO: when Tenant API is going out of Beta, we can remove this field
                "label": "Tenant name",
                "order": 2,
                "type": "str",
            },
            "client_id": {
                "label": "Client ID",
                "order": 3,
                "type": "str",
            },
            "auth_method": {
                "label": "Authentication Method",
                "order": 4,
                "type": "str",
                "display": "dropdown",
                "options": [
                    {"label": "Client Secret", "value": "secret"},
                    {"label": "Certificate", "value": "certificate"},
                ],
                "value": "secret",
            },
            "secret_value": {
                "label": "Secret value",
                "order": 5,
                "sensitive": True,
                "type": "str",
                "depends_on": [{"field": "auth_method", "value": "secret"}],
            },
            "certificate": {
                "label": "Content of certificate file",
                "display": "textarea",
                "sensitive": True,
                "order": 6,
                "type": "str",
                "depends_on": [{"field": "auth_method", "value": "certificate"}],
            },
            "private_key": {
                "label": "Content of private key file",
                "display": "textarea",
                "sensitive": True,
                "order": 7,
                "type": "str",
                "depends_on": [{"field": "auth_method", "value": "certificate"}],
            },
            "site_collections": {
                "display": "textarea",
                "label": "Comma-separated list of sites",
                "tooltip": "A comma-separated list of sites to ingest data from. If enumerating all sites, use * to include all available sites, or specify a list of site names. Otherwise, specify a list of site paths.",
                "order": 8,
                "type": "list",
                "value": "*",
            },
            "enumerate_all_sites": {
                "display": "toggle",
                "label": "Enumerate all sites?",
                "tooltip": "If enabled, sites will be fetched in bulk, then filtered down to the configured list of sites. This is efficient when syncing many sites. If disabled, each configured site will be fetched with an individual request. This is efficient when syncing fewer sites.",
                "order": 9,
                "type": "bool",
                "value": True,
            },
            "fetch_subsites": {
                "display": "toggle",
                "label": "Fetch sub-sites of configured sites?",
                "tooltip": "Whether subsites of the configured site(s) should be automatically fetched.",
                "order": 10,
                "type": "bool",
                "value": True,
                "depends_on": [{"field": "enumerate_all_sites", "value": False}],
            },
            "use_text_extraction_service": {
                "display": "toggle",
                "label": "Use text extraction service",
                "order": 11,
                "tooltip": "Requires a separate deployment of the Elastic Text Extraction Service. Requires that pipeline settings disable text extraction.",
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": False,
            },
            "use_document_level_security": {
                "display": "toggle",
                "label": "Enable document level security",
                "order": 12,
                "tooltip": "Document level security ensures identities and permissions set in Sharepoint Online are maintained in Elasticsearch. This enables you to restrict and personalize read-access users and groups have to documents in this index. Access control syncs ensure this metadata is kept up to date in your Elasticsearch documents.",
                "type": "bool",
                "value": False,
            },
            "fetch_drive_item_permissions": {
                "depends_on": [{"field": "use_document_level_security", "value": True}],
                "display": "toggle",
                "label": "Fetch drive item permissions",
                "order": 13,
                "tooltip": "Enable this option to fetch drive item specific permissions. This setting can increase sync time.",
                "type": "bool",
                "value": True,
            },
            "fetch_unique_page_permissions": {
                "depends_on": [{"field": "use_document_level_security", "value": True}],
                "display": "toggle",
                "label": "Fetch unique page permissions",
                "order": 14,
                "tooltip": "Enable this option to fetch unique page permissions. This setting can increase sync time. If this setting is disabled a page will inherit permissions from its parent site.",
                "type": "bool",
                "value": True,
            },
            "fetch_unique_list_permissions": {
                "depends_on": [{"field": "use_document_level_security", "value": True}],
                "display": "toggle",
                "label": "Fetch unique list permissions",
                "order": 15,
                "tooltip": "Enable this option to fetch unique list permissions. This setting can increase sync time. If this setting is disabled a list will inherit permissions from its parent site.",
                "type": "bool",
                "value": True,
            },
            "fetch_unique_list_item_permissions": {
                "depends_on": [{"field": "use_document_level_security", "value": True}],
                "display": "toggle",
                "label": "Fetch unique list item permissions",
                "order": 16,
                "tooltip": "Enable this option to fetch unique list item permissions. This setting can increase sync time. If this setting is disabled a list item will inherit permissions from its parent site.",
                "type": "bool",
                "value": True,
            },
            "expand_site_group_members": {
                "depends_on": [{"field": "use_document_level_security", "value": True}],
                "display": "toggle",
                "label": "Expand site group members",
                "order": 17,
                "tooltip": "When enabled, SharePoint site group members are written individually onto each document's access control list. Disable this for large site groups to store a compact site group token on documents instead, and resolve membership during access control syncs. Changing this setting requires a full content sync and access control sync.",
                "type": "bool",
                "value": True,
            },
            "acl_sync_concurrency": {
                "default_value": DEFAULT_PARALLEL_CONNECTION_COUNT,
                "depends_on": [{"field": "use_document_level_security", "value": True}],
                "display": "numeric",
                "label": "Maximum concurrent access control requests",
                "order": 18,
                "required": False,
                "tooltip": "Number of users processed in parallel during an access control sync. Lower this value if Microsoft Graph throttles the connector.",
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
        }

    async def validate_config(self):
        await super().validate_config()

        # Check that we can log in into Graph API
        await self.client.graph_api_token.get()

        # Check that we can log in into Sharepoint REST API
        await self.client.rest_api_token.get()

        # Check that tenant name is valid
        # Sadly we don't check that tenant name is actually the name
        # For the tenant id.
        # Seems like there's an API that allows this, but it's only in beta:
        # https://learn.microsoft.com/en-us/graph/api/managedtenants-tenant-get?view=graph-rest-beta&tabs=http
        # It also might not work cause permissions there are only delegated
        tenant_details = await self.client.tenant_details()

        if tenant_details is None or tenant_details["NameSpaceType"] == "Unknown":
            msg = f"Could not find tenant with name {self.configuration['tenant_name']}. Make sure that provided tenant name is valid."
            raise Exception(msg)

        # Check that we at least have permissions to fetch sites and actual site names are correct
        configured_root_sites = self.configuration["site_collections"]
        if WILDCARD in configured_root_sites:
            return

        retrieved_sites = []

        async for site_collection in self.client.site_collections():
            async for site in self.client.sites(
                site_collection["siteCollection"]["hostname"],
                configured_root_sites,
                self.configuration["enumerate_all_sites"],
            ):
                if self.configuration["enumerate_all_sites"]:
                    retrieved_sites.append(site["name"])
                else:
                    retrieved_sites.append(self._site_path_from_web_url(site["webUrl"]))

        missing = [x for x in configured_root_sites if x not in retrieved_sites]

        if missing:
            msg = f"The specified SharePoint sites [{', '.join(missing)}] could not be retrieved during sync. Examples of sites available on the tenant:[{', '.join(retrieved_sites[:5])}]."
            raise Exception(msg)

    def _site_path_from_web_url(self, web_url):
        url_parts = web_url.split("/sites/")
        site_path_parts = url_parts[1:]
        return "/sites/".join(
            site_path_parts
        )  # just in case there was a /sites/ in the site path

    def _decorate_with_access_control(self, document, access_control):
        if self._dls_enabled():
            document[ACCESS_CONTROL] = list(
                set(document.get(ACCESS_CONTROL, []) + access_control)
            )

        return document

    async def _site_access_control(self, site):
        """Fetches all permissions for all owners, members and visitors of a given site.
        All groups and/or persons, which have permissions for a given site are returned with their given identity prefix ("user", "group" or "email").
        For the given site all groups and its corresponding members and owners (username and/or email) are fetched.

        Returns:
            tuple:
              - list: access control list for a given site
                [
                    "user:spo-admin",
                    "user:spo-user",
                    "email:some.user@spo.com",
                    "group:1234-abcd-id"
                ]
            - list: subset of the former, applying only to site-admins for this site
                [
                  "user":spo-admin"
                ]
            - list: site members with edit-or-higher access, plus site-admins
                [
                    "user:spo-admin",
                    "user:spo-editor"
                ]
        """

        self._logger.debug(f"Looking at site: {site['id']} with url {site['webUrl']}")
        if not self._dls_enabled():
            return [], [], []

        def _is_site_admin(user):
            return user.get("IsSiteAdmin", False)

        access_control = set()
        site_admins_access_control = set()
        editors_access_control = set()

        try:
            async for role_assignment in self.client.site_role_assignments(
                site["webUrl"]
            ):
                member = role_assignment["Member"]
                member_access_control = set()
                member_access_control.update(
                    await self._get_access_control_from_role_assignment(
                        role_assignment,
                        site_id=site["id"],
                        site_web_url=site["webUrl"],
                    )
                )

                editors_access_control.update(
                    await self._get_access_control_from_role_assignment(
                        role_assignment, require_edit_access=True
                    )
                )

                if _is_site_admin(member):
                    # These are likely in the "Owners" group for the site
                    site_admins_access_control |= member_access_control

                access_control |= member_access_control

            # This fetches the "Site Collection Administrators", which is distinct from the "Owners" group of the site
            # however, both should have access to everything in the site, regardless of unique role assignments
            async for member in self.client.site_admins(site["webUrl"]):
                site_admins_access_control.update(
                    await self._access_control_for_member(member)
                )
        except PermissionsMissing as e:
            # Fail with an actionable error instead of the generic "unauthorized".
            msg = (
                f"Cannot read access control for site '{site['webUrl']}', required "
                "for Document Level Security. Reading SharePoint role assignments "
                "requires the 'Sites.FullControl.All' SharePoint application "
                "permission. Grant it to the App Registration (required for "
                "certificate / Entra ID app-only authentication), or disable "
                "Document Level Security if per-document permissions are not needed."
            )
            raise PermissionsMissing(msg) from e

        editors_access_control |= site_admins_access_control

        return (
            list(access_control),
            list(site_admins_access_control),
            list(editors_access_control),
        )

    def _dls_enabled(self):
        if self._features is None:
            return False

        if not self._features.document_level_security_enabled():
            return False

        return self.configuration["use_document_level_security"]

    def _expand_site_group_members(self):
        """Whether site groups are expanded into individual users on document ACLs.

        Default True preserves legacy behavior. When False (compact mode), documents
        receive a single site_group token and membership is resolved on identity docs.
        """
        return self.configuration.get("expand_site_group_members", True)

    def _acl_sync_concurrency(self):
        """How many users are processed in parallel during an access control sync.

        Falls back to the default for connectors configured before this setting
        existed, and for values that would stall the task pool.
        """
        configured = self.configuration.get("acl_sync_concurrency")
        if not configured or configured < 1:
            return DEFAULT_PARALLEL_CONNECTION_COUNT

        return configured

    async def _expand_site_group_members_access_control(
        self, site_web_url, site_group_id, role_assignment=None
    ):
        access_control = []
        if role_assignment is not None:
            users = nested_get_from_dict(role_assignment, ["Member", "Users"], [])
            for user in users:  # pyright: ignore
                access_control.extend(await self._access_control_for_member(user))
            return access_control

        users = await self.site_group_users(site_web_url, site_group_id)
        for site_group_user in users:
            access_control.extend(
                await self._access_control_for_member(site_group_user)
            )
        return access_control

    async def _site_group_access_control(
        self, site_web_url, site_group_id, site_id, role_assignment=None
    ):
        """Resolve site-group permissions, falling back to member expansion if compact
        tokens cannot be written safely."""
        if self._expand_site_group_members():
            return await self._expand_site_group_members_access_control(
                site_web_url, site_group_id, role_assignment=role_assignment
            )

        if site_id is not None:
            return [_prefix_site_group(site_id, site_group_id)]

        self._logger.warning(
            "Cannot write compact site_group token because site_id is missing "
            f"(group_id={site_group_id}); falling back to expanding site group members"
        )
        return await self._expand_site_group_members_access_control(
            site_web_url, site_group_id, role_assignment=role_assignment
        )

    def access_control_query(self, access_control):
        return es_access_control_query(access_control)

    async def _user_access_control_doc(self, user):
        """Constructs a user access control document, which will be synced to the corresponding access control index.
        The `_id` of the user access control document will either be the username (can also be the email sometimes) or the email itself.
        Note: the `_id` field won't be prefixed with the corresponding identity prefix ("user" or "email").
        The document contains all groups of a user and his email and/or username under `query.template.params.access_control`.

        Returns:
            dict: dictionary representing a user access control document
            {
                "_id": "some.user@spo.com",
                "identity": {
                    "email": "email:some.user@spo.com",
                    "username": "user:some.user",
                    "user_id": "user_id:some user id"
                },
                "created_at": "2023-06-30 12:00:00",
                "query": {
                    "template": {
                        "params": {
                            "access_control": [
                                "email:some.user@spo.com",
                                "user:some.user",
                                "group:1234-abcd-id"
                            ]
                        }
                    }
                }
            }
        """

        if "UserName" in user:
            username_field = "UserName"
        elif "userPrincipalName" in user:
            username_field = "userPrincipalName"
        else:
            return

        email = user.get("EMail", user.get("mail", None))
        username = user[username_field]
        prefixed_groups = set()

        expanded_member_groups = user.get("transitiveMemberOf", [])
        if len(expanded_member_groups) < SPO_MAX_EXPAND_SIZE:
            for group in expanded_member_groups:
                prefixed_groups.add(_prefix_group(group.get("id", None)))
        else:
            self._logger.debug(
                f"User {username}: {email} belongs to a lot of groups - paging them separately"
            )
            async for group in self.client.groups_user_transitive_member_of(user["id"]):
                group_id = group["id"]
                if group_id:
                    prefixed_groups.add(_prefix_group(group_id))

        prefixed_mail = _prefix_email(email)
        prefixed_username = _prefix_user(username)
        prefixed_user_id = _prefix_user_id(user.get("id"))
        id_ = email if email else username

        access_control = list(
            {prefixed_mail, prefixed_username, prefixed_user_id}.union(prefixed_groups)
        )

        created_at = _parse_created_date_time(user.get("createdDateTime"))

        return {
            # For `_id` we're intentionally using the email/username without the prefix
            "_id": id_,
            "identity": {
                "email": prefixed_mail,
                "username": prefixed_username,
                "user_id": prefixed_user_id,
            },
            "created_at": created_at,
        } | self.access_control_query(access_control)

    async def get_access_control(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Yields an access control document for every user of a site.
        Note: this method will cache users and emails it has already and skip the ingestion for those.

        Users are processed concurrently (up to `acl_sync_concurrency` at a time)
        to parallelise the Graph API calls required for group membership expansion.
        See: https://github.com/elastic/connectors/issues/4435

        When expand_site_group_members is False, also enriches identity docs with
        site_group tokens for SharePoint site group memberships so document ACLs
        can stay compact.

        Yields:
             dict: dictionary representing a user access control document
        """

        if not self._dls_enabled():
            self._logger.warning("DLS is not enabled. Skipping")
            return

        already_seen_ids = set()
        seen_lock = asyncio.Lock()

        async def _check_and_mark_seen(*ids) -> bool:
            async with seen_lock:
                for id_ in ids:
                    if id_ and id_ in already_seen_ids:
                        self._logger.debug(f"We've already seen {id_}")
                        return True
                for id_ in ids:
                    if id_:
                        already_seen_ids.add(id_)
                return False

        results: asyncio.Queue = asyncio.Queue()

        site_group_tokens_by_acl_token = {}
        eeeu_site_group_tokens = set()

        if not self._expand_site_group_members():
            (
                site_group_tokens_by_acl_token,
                eeeu_site_group_tokens,
            ) = await self._build_site_group_token_index()

        async def process_user(user):
            email = user.get("EMail", user.get("mail", None))
            username = user.get("UserName", user.get("userPrincipalName", None))
            self._logger.debug(f"Detected a person: {username}: {email}")

            if await _check_and_mark_seen(email, username):
                return

            person_access_control_doc = await self._user_access_control_doc(user)
            if person_access_control_doc:
                if not self._expand_site_group_members():
                    self._apply_site_group_tokens_to_identity(
                        person_access_control_doc,
                        user,
                        site_group_tokens_by_acl_token,
                        eeeu_site_group_tokens,
                    )
                await results.put(person_access_control_doc)

        self._logger.info("Fetching all users")
        task_pool = ConcurrentTasks(max_concurrency=self._acl_sync_concurrency())
        try:
            async for user in self.client.active_users_with_groups():
                await task_pool.put(lambda u=user: process_user(u))
                # Drain any completed results without blocking
                while not results.empty():
                    yield results.get_nowait()

            # Wait for all in-flight tasks to finish, propagating any worker errors
            await task_pool.join(raise_on_error=True)
        finally:
            # Cancel any tasks still in flight if the generator is closed early
            # or an exception is raised during enumeration
            task_pool.cancel()
            with contextlib.suppress(Exception):
                await task_pool.join(raise_on_error=False)

        # Drain remaining results after all tasks have completed.
        # Note: if task_pool.join(raise_on_error=True) raised above, remaining buffered
        # results are dropped and the ACL index may remain partially populated.
        while not results.empty():
            yield results.get_nowait()

    def _apply_site_group_tokens_to_identity(
        self,
        user_doc,
        user,
        site_group_tokens_by_acl_token,
        eeeu_site_group_tokens,
    ):
        site_group_tokens = set()
        if not _is_guest_user(user):
            site_group_tokens.update(eeeu_site_group_tokens)

        access_control = user_doc["query"]["template"]["params"].get(
            "access_control", []
        )
        for token in access_control:
            site_group_tokens.update(site_group_tokens_by_acl_token.get(token, set()))

        if site_group_tokens:
            user_doc["query"]["template"]["params"]["access_control"] = list(
                set(access_control).union(site_group_tokens)
            )

    async def _build_site_group_token_index(self):
        """Map identity ACL tokens to compact site_group tokens from site memberships."""
        site_group_tokens_by_acl_token = {}
        eeeu_site_group_tokens = set()
        unmatched_members = 0
        indexed_members = 0
        everyone_except_external_users = "group:EveryoneExceptExternalUsers"

        self._logger.info(
            "Compact site-group DLS enabled: building site group membership index"
        )

        async for site_collection in self.site_collections():
            async for site in self.sites(
                site_collection["siteCollection"]["hostname"],
                self.configuration["site_collections"],
            ):
                site_id = site["id"]
                site_web_url = site["webUrl"]

                async for site_group in self.client.site_groups(site_web_url):
                    group_id = site_group.get("Id")
                    if group_id is None:
                        continue

                    site_group_token = _prefix_site_group(site_id, group_id)
                    for member in await self.site_group_users(site_web_url, group_id):
                        member_tokens = await self._access_control_for_member(member)
                        if not member_tokens:
                            unmatched_members += 1
                            self._logger.debug(
                                "Site group member could not be resolved to access "
                                f"control tokens (site={site_web_url}, group={group_id}, "
                                f"title={member.get('Title')})"
                            )
                            continue

                        if everyone_except_external_users in member_tokens:
                            eeeu_site_group_tokens.add(site_group_token)
                        else:
                            for token in member_tokens:
                                site_group_tokens_by_acl_token.setdefault(
                                    token, set()
                                ).add(site_group_token)
                        indexed_members += 1

        self._logger.info(
            "Site group membership index complete: "
            f"{indexed_members} members indexed, {unmatched_members} members unresolved, "
            f"{len(eeeu_site_group_tokens)} EEEU site groups"
        )
        if unmatched_members:
            self._logger.warning(
                f"{unmatched_members} SharePoint site group members could not be resolved "
                "to access control tokens; users may not see documents protected by the "
                "related compact site_group tokens"
            )

        return site_group_tokens_by_acl_token, eeeu_site_group_tokens

    async def site_group_users(self, site_web_url, site_group_id):
        """
        Fetches the users of a given site group. Checks in-memory cache before making an API call.

        Parameters:
        - site_web_url (str): The URL of the site collection.
        - site_group_id (int): The ID of the site group.

        Returns:
        - list: List of users for the given site group.
        """

        cache_key = (site_web_url, site_group_id)

        # Check cache first
        if cache_key in self.site_group_cache:
            self._logger.debug(
                f"Cache hit for site_web_url: {site_web_url}, site_group_id: {site_group_id}. Returning cached sitegroup members."
            )
            return self.site_group_cache[cache_key]

        # If not in cache, fetch the users
        users = []
        async for site_group_user in self.client.site_groups_users(
            site_web_url, site_group_id
        ):
            users.append(site_group_user)

        # Cache the result
        self.site_group_cache[cache_key] = users
        return users

    async def _drive_items_batch_with_permissions(
        self, drive_id, drive_items_batch, site_web_url, site_id=None
    ):
        """Decorate a batch of drive items with their permissions using one API request.

        Args:
            drive_id (int): id of the drive, where the drive items reside
            drive_items_batch (list): list of drive items to decorate with permissions
            site_web_url (str): web URL of the parent site
            site_id (str): Graph site id (needed for compact site_group tokens)

        Yields:
            drive_item (dict): drive item with or without permissions depending on the config value of `fetch_drive_item_permissions`
        """

        if (
            not self._dls_enabled()
            or not self.configuration["fetch_drive_item_permissions"]
        ):
            for drive_item in drive_items_batch:
                yield drive_item

            return

        def _is_item_deleted(drive_item):
            return self.drive_item_operation(drive_item) == OP_DELETE

        # Don't fetch access controls for deleted drive items
        deleted_drive_items = [
            drive_item
            for drive_item in drive_items_batch
            if _is_item_deleted(drive_item)
        ]
        for drive_item in deleted_drive_items:
            yield drive_item

        # Fetch access controls only for upserts
        upsert_ids_to_items = {
            drive_item["id"]: drive_item
            for drive_item in drive_items_batch
            if not _is_item_deleted(drive_item)
        }
        upsert_drive_items_ids = list(upsert_ids_to_items.keys())

        async for permissions_response in self.client.drive_items_permissions_batch(
            drive_id, upsert_drive_items_ids
        ):
            drive_item_id = permissions_response.get("id")
            if permissions_response.get("status") == 404:
                # Deleted since the delta page was fetched
                self._logger.debug(
                    f"Skipping drive item {drive_item_id}: it no longer exists"
                )
                continue

            drive_item = upsert_ids_to_items.get(drive_item_id)
            permissions = nested_get_from_dict(
                permissions_response, ["body", "value"], []
            )

            if drive_item:
                yield await self._with_drive_item_permissions(
                    drive_item, permissions, site_web_url, site_id=site_id
                )

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        max_drive_item_age = None

        self.init_sync_cursor()

        if filtering is not None and filtering.has_advanced_rules():
            advanced_rules = filtering.get_advanced_rules()
            max_drive_item_age = advanced_rules["skipExtractingDriveItemsOlderThan"]

        async for site_collection in self.site_collections():
            yield site_collection, None

            async for site in self.sites(
                site_collection["siteCollection"]["hostname"],
                self.configuration["site_collections"],
            ):
                (
                    site_access_control,
                    site_admin_access_control,
                    site_editors_access_control,
                ) = await self._site_access_control(site)

                yield (
                    self._decorate_with_access_control(site, site_access_control),
                    None,
                )

                async for site_drive in self.site_drives(site):
                    yield (
                        self._decorate_with_access_control(
                            site_drive, site_access_control
                        ),
                        None,
                    )

                    async for page in self._sync_drive_items(site_drive["id"]):
                        for drive_items_batch in iterable_batches_generator(
                            page.items, SPO_API_MAX_BATCH_SIZE
                        ):
                            async for (
                                drive_item
                            ) in self._drive_items_batch_with_permissions(
                                site_drive["id"],
                                drive_items_batch,
                                site["webUrl"],
                                site_id=site["id"],
                            ):
                                drive_item["_id"] = drive_item["id"]
                                drive_item["object_type"] = "drive_item"
                                drive_item["_timestamp"] = drive_item.get(
                                    "lastModifiedDateTime"
                                )

                                # Drive items should inherit site access controls only if
                                # 'fetch_drive_item_permissions' is disabled in the config
                                if not self.configuration[
                                    "fetch_drive_item_permissions"
                                ]:
                                    drive_item = self._decorate_with_access_control(
                                        drive_item, site_access_control
                                    )

                                yield (
                                    drive_item,
                                    self.download_function(
                                        drive_item, max_drive_item_age
                                    ),
                                )

                        self.update_drive_delta_link(
                            drive_id=site_drive["id"], link=page.delta_link()
                        )

                # Sync site list and site list items
                async for site_list in self.site_lists(site, site_access_control):
                    # Always include site admins in site list access controls
                    site_list = self._decorate_with_access_control(
                        site_list, site_admin_access_control
                    )
                    yield site_list, None

                    async for list_item, download_func in self.site_list_items(
                        site=site,
                        site_list_id=site_list["id"],
                        site_list_name=site_list["name"],
                        site_access_control=site_access_control,
                    ):
                        # Always include site admins in list item access controls
                        list_item = self._decorate_with_access_control(
                            list_item, site_admin_access_control
                        )
                        yield list_item, download_func

                # Sync site pages
                async for site_page in self.site_pages(
                    site, site_access_control, site_editors_access_control
                ):
                    # Always include site admins in site page access controls
                    site_page = self._decorate_with_access_control(
                        site_page, site_admin_access_control
                    )
                    yield site_page, None

    async def get_docs_incrementally(self, sync_cursor, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        self._sync_cursor = sync_cursor
        timestamp = iso_zulu()

        if not self._sync_cursor:
            msg = "Unable to start incremental sync. Please perform a full sync to re-enable incremental syncs."
            raise SyncCursorEmpty(msg)

        max_drive_item_age = None

        if filtering is not None and filtering.has_advanced_rules():
            advanced_rules = filtering.get_advanced_rules()
            max_drive_item_age = advanced_rules["skipExtractingDriveItemsOlderThan"]

        async for site_collection in self.site_collections():
            yield site_collection, None, OP_INDEX

            async for site in self.sites(
                site_collection["siteCollection"]["hostname"],
                self.configuration["site_collections"],
                # Drive item changes don't reliably update site lastModifiedDateTime;
                # visit all sites so drive delta links are still consumed.
                check_timestamp=False,
            ):
                (
                    site_access_control,
                    site_admin_access_control,
                    site_editors_access_control,
                ) = await self._site_access_control(site)

                yield (
                    self._decorate_with_access_control(site, site_access_control),
                    None,
                    OP_INDEX,
                )

                # Edit operation on a drive_item doesn't update the
                # lastModifiedDateTime of the parent site_drive. Therefore, we
                # set check_timestamp to False when iterating over site_drives.
                async for site_drive in self.site_drives(site, check_timestamp=False):
                    yield (
                        self._decorate_with_access_control(
                            site_drive, site_access_control
                        ),
                        None,
                        OP_INDEX,
                    )

                    async for page in self._sync_drive_items(site_drive["id"]):
                        for drive_items_batch in iterable_batches_generator(
                            page.items, SPO_API_MAX_BATCH_SIZE
                        ):
                            async for (
                                drive_item
                            ) in self._drive_items_batch_with_permissions(
                                site_drive["id"],
                                drive_items_batch,
                                site["webUrl"],
                                site_id=site["id"],
                            ):
                                drive_item["_id"] = drive_item["id"]
                                drive_item["object_type"] = "drive_item"
                                drive_item["_timestamp"] = drive_item.get(
                                    "lastModifiedDateTime"
                                )

                                # Drive items should inherit site access controls only if
                                # 'fetch_drive_item_permissions' is disabled in the config
                                if not self.configuration[
                                    "fetch_drive_item_permissions"
                                ]:
                                    drive_item = self._decorate_with_access_control(
                                        drive_item, site_access_control
                                    )

                                yield (
                                    drive_item,
                                    self.download_function(
                                        drive_item, max_drive_item_age
                                    ),
                                    self.drive_item_operation(drive_item),
                                )

                        self.update_drive_delta_link(
                            drive_id=site_drive["id"], link=page.delta_link()
                        )

                # Sync site list and site list items
                async for site_list in self.site_lists(
                    site, site_access_control, check_timestamp=True
                ):
                    # Always include site admins in site list access controls
                    site_list = self._decorate_with_access_control(
                        site_list, site_admin_access_control
                    )
                    yield site_list, None, OP_INDEX

                    async for list_item, download_func in self.site_list_items(
                        site=site,
                        site_list_id=site_list["id"],
                        site_list_name=site_list["name"],
                        site_access_control=site_access_control,
                        check_timestamp=True,
                    ):
                        # Always include site admins in list item access controls
                        list_item = self._decorate_with_access_control(
                            list_item, site_admin_access_control
                        )
                        yield list_item, download_func, OP_INDEX

                # Sync site pages
                async for site_page in self.site_pages(
                    site,
                    site_access_control,
                    site_editors_access_control,
                    check_timestamp=True,
                ):
                    # Always include site admins in site page access controls
                    site_page = self._decorate_with_access_control(
                        site_page, site_admin_access_control
                    )
                    yield site_page, None, OP_INDEX

        self.update_sync_timestamp_cursor(timestamp)

    async def site_collections(self):
        async for site_collection in self.client.site_collections():
            site_collection["_id"] = site_collection["webUrl"]
            site_collection["object_type"] = "site_collection"

            yield site_collection

    async def sites(self, hostname, collections, check_timestamp=False):
        async for site in self.client.sites(
            hostname,
            collections,
            enumerate_all_sites=self.configuration["enumerate_all_sites"],
            fetch_subsites=self.configuration["fetch_subsites"],
        ):  # TODO: simplify and eliminate root call
            if not check_timestamp or (
                check_timestamp
                and site["lastModifiedDateTime"] >= self.last_sync_time()
            ):
                site["_id"] = site["id"]
                site["object_type"] = "site"

                yield site

    async def site_drives(self, site, check_timestamp=False):
        async for site_drive in self.client.site_drives(site["id"]):
            if not check_timestamp or (
                check_timestamp
                and site_drive["lastModifiedDateTime"] >= self.last_sync_time()
            ):
                site_drive["_id"] = site_drive["id"]
                site_drive["object_type"] = "site_drive"

                yield site_drive

    async def _with_drive_item_permissions(
        self, drive_item, drive_item_permissions, site_web_url, site_id=None
    ):
        """Decorates a drive item with its permissions.

        Args:
            drive_item (dict): drive item to fetch the permissions for.
            drive_item_permissions (list): drive item permissions to add to the drive_item.
            site_web_url (str): web URL of the parent site.
            site_id (str): Graph site id (needed for compact site_group tokens).

        Returns:
            drive_item (dict): drive item decorated with its permissions.

        Example permissions for a drive item:

        {
              ...
              "grantedTo": { ... },
              "grantedToV2": {
                "user": {
                  "id": "5D33DD65C6932946",
                  "displayName": "Robin Danielsen"
                },
                "siteUser": {
                  "id": "1",
                  "displayName": "Robin Danielsen",
                  "loginName": "Robin Danielsen"
                },
                "group": {
                  "id": "23234DAJFKA234",
                  "displayName": "Some group",
                },
                "siteGroup": {
                  "id": "2",
                  "displayName": "Some group"
                }
              }
        }

        "grantedTo" has been deprecated, so we only fetch the permissions under "grantedToV2".
        A drive item can have six different identities assigned to it: "application", "device", "group", "user", "siteGroup" and "siteUser".
        In this context we'll only fetch "group", "user", "siteGroup" and "siteUser" and prefix them with different strings to make them distinguishable from each other.

        Note: A "siteUser" can be related to a "user", but not necessarily (same for "group" and "siteGroup").
        """
        if not self.configuration["fetch_drive_item_permissions"]:
            return drive_item

        def _get_id(permissions, label):
            return nested_get_from_dict(permissions, [label, "id"])

        def _get_email(permissions, label):
            return nested_get_from_dict(permissions, [label, "email"])

        def _get_login_name(permissions, label):
            identity = permissions.get(label, {})
            login_name = identity.get("loginName", "")
            if login_name.startswith("i:0#.f|membership|"):
                return login_name.split("|")[-1]

        drive_item_id = drive_item.get("id")
        access_control = []

        identities = []
        for permission in drive_item_permissions:
            granted_to_v2 = permission.get("grantedToV2")
            if granted_to_v2:
                identities.append(granted_to_v2)
            granted_to_identity_v2 = permission.get("grantedToIdentitiesV2", [])
            identities.extend(granted_to_identity_v2)

        if not identities:
            self._logger.debug(
                f"'grantedToV2' and 'grantedToIdentitiesV2' missing for drive item (id: '{drive_item_id}'). Skipping permissions..."
            )
            self._logger.warning(
                f"Drive item permissions were: {drive_item_permissions}"
            )
            return drive_item

        for identity in identities:
            user_id = _get_id(identity, "user")
            group_id = _get_id(identity, "group")
            site_group_id = _get_id(identity, "siteGroup")
            site_user_email = _get_email(identity, "siteUser")
            site_user_username = _get_login_name(identity, "siteUser")

            if user_id:
                access_control.append(_prefix_user_id(user_id))

            if group_id:
                access_control.append(_prefix_group(group_id))

            if site_user_email:
                access_control.append(_prefix_email(site_user_email))

            if site_user_username:
                access_control.append(_prefix_user(site_user_username))

            if site_group_id:
                access_control.extend(
                    await self._site_group_access_control(
                        site_web_url,
                        site_group_id,
                        site_id,
                    )
                )

        return self._decorate_with_access_control(drive_item, access_control)

    async def drive_items(self, site_drive, max_drive_item_age):
        async for page in self.client.drive_items(site_drive["id"]):
            for drive_item in page:
                drive_item["_id"] = drive_item["id"]
                drive_item["object_type"] = "drive_item"
                drive_item["_timestamp"] = drive_item["lastModifiedDateTime"]

                yield drive_item, self.download_function(drive_item, max_drive_item_age)

    async def _inherited_list_item_access_control(
        self,
        site_id,
        site_web_url,
        site_list_name,
        list_item_id,
        require_edit_access=False,
    ):
        """Resolves permissions of a list item that does not have unique permissions.

        Such an item inherits permissions from its nearest ancestor with unique
        permissions, which can be a parent folder or the list, not only the site.

        Returns:
            list: access control of that ancestor; None if the item inherits from
            the site; an empty list if the ancestor could not be resolved (fail
            closed for DLS).
        """
        ancestor_type = await self.client.site_list_item_first_unique_ancestor_type(
            site_web_url, site_list_name, list_item_id
        )

        if ancestor_type is ANCESTOR_LOOKUP_FAILED:
            self._logger.warning(
                f"Could not resolve permission ancestor for list item '{list_item_id}' in list '{site_list_name}'; applying empty access control"
            )
            return []

        if ancestor_type == SHAREPOINT_WEB_ODATA_TYPE:
            return None

        self._logger.debug(
            f"List item with id '{list_item_id}' inherits permissions from a parent object of type '{ancestor_type}'. Ignoring parent site permissions."
        )

        access_control = []
        async for (
            role_assignment
        ) in self.client.site_list_item_first_unique_ancestor_role_assignments(
            site_web_url, site_list_name, list_item_id
        ):
            access_control.extend(
                await self._get_access_control_from_role_assignment(
                    role_assignment,
                    site_id=site_id,
                    site_web_url=site_web_url,
                    require_edit_access=require_edit_access,
                )
            )

        return access_control

    async def site_list_items(
        self,
        site,
        site_list_id,
        site_list_name,
        site_access_control,
        check_timestamp=False,
    ):
        site_id = site.get("id")
        site_web_url = site.get("webUrl")
        site_collection = nested_get_from_dict(site, ["siteCollection", "hostname"])
        async for list_item in self.client.site_list_items(site_id, site_list_id):
            if not check_timestamp or (
                check_timestamp
                and list_item["lastModifiedDateTime"] >= self.last_sync_time()
            ):
                # List Item IDs are unique within list.
                # Therefore we mix in site_list id to it to make sure they are
                # globally unique.
                # Also we need to remember original ID because when a document
                # is yielded, its "id" field is overwritten with content of "_id" field
                list_item_natural_id = list_item["id"]
                list_item["_id"] = f"{site_list_id}-{list_item['id']}"
                list_item["object_type"] = "list_item"

                content_type = list_item["contentType"]["name"]

                if (
                    content_type
                    in [
                        "Web Template Extensions",
                        "Client Side Component Manifests",
                    ]
                ):  # TODO: make it more flexible. For now I ignore them cause they 404 all the time
                    continue

                has_unique_role_assignments = False

                if (
                    self._dls_enabled()
                    and self.configuration["fetch_unique_list_item_permissions"]
                ):
                    has_unique_role_assignments = (
                        await self.client.site_list_item_has_unique_role_assignments(
                            site_web_url, site_list_name, list_item_natural_id
                        )
                    )

                    if has_unique_role_assignments:
                        self._logger.debug(
                            f"Fetching unique permissions for list item with id '{list_item_natural_id}'. Ignoring parent site permissions."
                        )

                        list_item_access_control = []

                        async for (
                            role_assignment
                        ) in self.client.site_list_item_role_assignments(
                            site_web_url, site_list_name, list_item_natural_id
                        ):
                            list_item_access_control.extend(
                                await self._get_access_control_from_role_assignment(
                                    role_assignment,
                                    site_id=site_id,
                                    site_web_url=site_web_url,
                                )
                            )

                        list_item = self._decorate_with_access_control(
                            list_item, list_item_access_control
                        )

                if not has_unique_role_assignments:
                    list_item_access_control = None

                    if (
                        self._dls_enabled()
                        and self.configuration["fetch_unique_list_item_permissions"]
                    ):
                        # Item may inherit from a parent folder or list with unique permissions
                        list_item_access_control = (
                            await self._inherited_list_item_access_control(
                                site_id,
                                site_web_url,
                                site_list_name,
                                list_item_natural_id,
                            )
                        )

                    list_item = self._decorate_with_access_control(
                        list_item,
                        site_access_control
                        if list_item_access_control is None
                        else list_item_access_control,
                    )

                if "Attachments" in list_item["fields"]:
                    async for (
                        list_item_attachment
                    ) in self.client.site_list_item_attachments(
                        site_web_url, site_list_name, list_item_natural_id
                    ):
                        list_item_attachment["_id"] = list_item_attachment["odata.id"]
                        list_item_attachment["object_type"] = "list_item_attachment"
                        list_item_attachment["_timestamp"] = list_item[
                            "lastModifiedDateTime"
                        ]
                        list_item_attachment["_original_filename"] = (
                            list_item_attachment.get("FileName", "")
                        )
                        if (
                            "ServerRelativePath" in list_item_attachment
                            and "DecodedUrl"
                            in list_item_attachment.get("ServerRelativePath", {})
                        ):
                            list_item_attachment["webUrl"] = (
                                f"https://{site_collection}{list_item_attachment['ServerRelativePath']['DecodedUrl']}"
                            )
                        else:
                            self._logger.debug(
                                f"Unable to populate webUrl for list item attachment {list_item_attachment['_id']}"
                            )

                        if self._dls_enabled():
                            list_item_attachment[ACCESS_CONTROL] = list_item.get(
                                ACCESS_CONTROL, []
                            )

                        attachment_download_func = partial(
                            self.get_attachment_content, list_item_attachment
                        )
                        yield list_item_attachment, attachment_download_func

                yield list_item, None

    async def site_lists(self, site, site_access_control, check_timestamp=False):
        async for site_list in self.client.site_lists(site["id"]):
            site_list_name = site_list.get("name")
            if site_list_name in EXCLUDED_SHAREPOINT_LIST_NAMES:
                self._logger.debug(
                    f"Skipping excluded SharePoint list '{site_list_name}' "
                    f"on site '{site.get('webUrl', site.get('id'))}'"
                )
                continue

            if not check_timestamp or (
                check_timestamp
                and site_list["lastModifiedDateTime"] >= self.last_sync_time()
            ):
                site_list["_id"] = site_list["id"]
                site_list["object_type"] = "site_list"
                site_url = site["webUrl"]

                has_unique_role_assignments = False

                if (
                    self._dls_enabled()
                    and self.configuration["fetch_unique_list_permissions"]
                ):
                    has_unique_role_assignments = (
                        await self.client.site_list_has_unique_role_assignments(
                            site_url, site_list_name
                        )
                    )

                    if has_unique_role_assignments:
                        self._logger.debug(
                            f"Fetching unique list permissions for list with id '{site_list['_id']}'. Ignoring parent site permissions."
                        )

                        site_list_access_control = []

                        async for (
                            role_assignment
                        ) in self.client.site_list_role_assignments(
                            site_url, site_list_name
                        ):
                            site_list_access_control.extend(
                                await self._get_access_control_from_role_assignment(
                                    role_assignment,
                                    site_id=site["id"],
                                    site_web_url=site_url,
                                )
                            )

                        site_list = self._decorate_with_access_control(
                            site_list, site_list_access_control
                        )

                if not has_unique_role_assignments:
                    site_list = self._decorate_with_access_control(
                        site_list, site_access_control
                    )

                yield site_list

    async def _get_access_control_from_role_assignment(
        self,
        role_assignment,
        site_id=None,
        site_web_url=None,
        require_edit_access=False,
    ):
        """Extracts access control from a role assignment.

        Args:
            role_assignment (dict): dictionary representing a role assignment.
            site_id (str): Graph site id (needed for compact site_group tokens).
            site_web_url (str): SharePoint site URL (needed for site group fallback).
            require_edit_access (bool): when True, return only members with edit access.

        Returns:
            access_control (list): list of usernames and dynamic group ids, which have the role assigned.

        A role can be assigned to a user directly or to a group (and therefore indirectly to the users beneath).
        If any role is assigned to a user this means at least "read" access.
        """

        def _grants_access(role_assignment):
            bindings = role_assignment.get("RoleDefinitionBindings", [])

            # If there is no permission information, default to restrict access
            if not bindings:
                self._logger.debug(
                    f"No RoleDefinitionBindings found for '{role_assignment.get('odata.id')}'"
                )
                return False

            for binding in bindings:
                # full explanation of the bit-math: https://stackoverflow.com/questions/51897160/how-to-parse-getusereffectivepermissions-sharepoint-response-in-java
                # this approach was confirmed as valid by a Microsoft Sr. Support Escalation Engineer
                base_permission_low = int(
                    nested_get_from_dict(binding, ["BasePermissions", "Low"], "0")  # pyright: ignore
                )
                role_type_kind = binding.get("RoleTypeKind", 0)
                if require_edit_access:
                    if (base_permission_low & EDIT_ITEM_MASK) or (
                        role_type_kind in EDIT_ROLE_TYPES
                    ):
                        return True
                elif (
                    (base_permission_low & VIEW_ITEM_MASK)
                    or (base_permission_low & VIEW_PAGE_MASK)
                    or (role_type_kind in VIEW_ROLE_TYPES)
                ):
                    return True

            return False

        if not _grants_access(role_assignment):
            return []

        access_control = []
        identity_type = nested_get_from_dict(
            role_assignment, ["Member", "odata.type"], ""
        )
        is_group = identity_type == "SP.Group"
        is_user = identity_type == "SP.User"

        if is_group:
            group_id = nested_get_from_dict(role_assignment, ["Member", "Id"])
            if group_id is None:
                group_id = role_assignment.get("PrincipalId")
            if group_id is not None:
                access_control.extend(
                    await self._site_group_access_control(
                        site_web_url=site_web_url,
                        site_group_id=group_id,
                        site_id=site_id,
                        role_assignment=role_assignment,
                    )
                )
            elif nested_get_from_dict(role_assignment, ["Member", "Users"], []):
                access_control.extend(
                    await self._expand_site_group_members_access_control(
                        site_web_url=site_web_url,
                        site_group_id=group_id,
                        role_assignment=role_assignment,
                    )
                )
            else:
                self._logger.warning(
                    "Cannot resolve site group for role assignment "
                    f"'{role_assignment.get('odata.id')}': group_id is missing"
                )
        elif is_user:
            member = role_assignment.get("Member", {})
            access_control.extend(await self._access_control_for_member(member))
        else:
            self._logger.debug(
                f"Skipping unique page permissions for identity type '{identity_type}'."
            )

        return access_control

    async def site_pages(
        self,
        site,
        site_access_control,
        site_editors_access_control,
        check_timestamp=False,
    ):
        site_id = site["id"]
        url = site["webUrl"]
        site_pages_list_title = None  # localized, resolved once per site when needed
        async for site_page in self.client.site_pages(url):
            if not check_timestamp or (
                check_timestamp and site_page["Modified"] >= self.last_sync_time()
            ):
                # site page object has multiple ids:
                # - Id - not globally unique, just an increment, e.g. 1, 2, 3, 4
                # - GUID - not globally unique, though it's a real guid
                # - odata.id - not even sure what this id is
                # Therefore, we generate id combining unique site id with site page id that is unique within this site
                # Careful with format - changing other ids can overlap with this one if they follow the format of:
                # {site_id}-{some_name_or_string_id}-{autoincremented_id}
                site_page["_id"] = f"{site_id}-site_page-{site_page['Id']}"
                site_page["object_type"] = "site_page"

                published = _is_page_published(site_page.get("OData__UIVersionString"))
                site_page["published"] = published
                if not published:
                    self._logger.debug(
                        f"Unpublished site page '{site_page['_id']}'; restricting ACL to owners/editors."
                    )

                has_unique_role_assignments = False

                # ignore parent site permissions and use unique per page permissions ("unique permissions" means breaking the inheritance to the parent site)
                if (
                    self._dls_enabled()
                    and self.configuration["fetch_unique_page_permissions"]
                ):
                    has_unique_role_assignments = (
                        await self.client.site_page_has_unique_role_assignments(
                            url, site_page["Id"]
                        )
                    )

                    if has_unique_role_assignments:
                        self._logger.debug(
                            f"Fetching unique page permissions for page with id '{site_page['_id']}'. Ignoring parent site permissions."
                        )

                        page_access_control = []

                        async for (
                            role_assignment
                        ) in self.client.site_page_role_assignments(
                            url, site_page["Id"]
                        ):
                            page_access_control.extend(
                                await self._get_access_control_from_role_assignment(
                                    role_assignment,
                                    site_id=site_id,
                                    site_web_url=url,
                                    require_edit_access=not published,
                                )
                            )

                        site_page = self._decorate_with_access_control(
                            site_page, page_access_control
                        )

                if not has_unique_role_assignments:
                    inherited_access_control = None

                    if (
                        self._dls_enabled()
                        and self.configuration["fetch_unique_page_permissions"]
                    ):
                        if site_pages_list_title is None:
                            site_pages_list_title = (
                                await self.client.site_pages_list_title(url)
                            )
                        # Page may inherit from a parent folder or list with unique permissions
                        inherited_access_control = (
                            await self._inherited_list_item_access_control(
                                site_id,
                                url,
                                site_pages_list_title,
                                site_page["Id"],
                                require_edit_access=not published,
                            )
                        )

                    if inherited_access_control is None:
                        inherited_access_control = (
                            site_access_control
                            if published
                            else site_editors_access_control
                        )
                    site_page = self._decorate_with_access_control(
                        site_page, inherited_access_control
                    )

                for html_field in [
                    "LayoutWebpartsContent",
                    "CanvasContent1",
                    "WikiField",
                ]:
                    if html_field in site_page:
                        site_page[html_field] = html_to_text(site_page[html_field])

                yield site_page

    def init_sync_cursor(self):
        if not self._sync_cursor:
            self._sync_cursor = {
                CURSOR_SITE_DRIVE_KEY: {},
                CURSOR_SYNC_TIMESTAMP: iso_zulu(),
            }

        return self._sync_cursor

    def update_drive_delta_link(self, drive_id, link):
        if not link:
            return

        self._sync_cursor[CURSOR_SITE_DRIVE_KEY][drive_id] = link

    def clear_drive_delta_link(self, drive_id):
        site_drives = self._sync_cursor.get(CURSOR_SITE_DRIVE_KEY)
        if site_drives and drive_id in site_drives:
            del site_drives[drive_id]

    async def _sync_drive_items(self, drive_id):
        try:
            async for page in self.client.drive_items(
                drive_id, url=self.get_drive_delta_link(drive_id)
            ):
                yield page
        except DeltaLinkExpired as e:
            self.clear_drive_delta_link(drive_id)
            msg = (
                f"Drive delta sync failed for drive '{drive_id}' after 410 Gone "
                "recovery attempt. Run a full sync after the issue is resolved."
            )
            raise DeltaLinkExpired(msg) from e

    def get_drive_delta_link(self, drive_id):
        return nested_get_from_dict(
            self._sync_cursor, [CURSOR_SITE_DRIVE_KEY, drive_id]
        )

    def drive_item_operation(self, item):
        if "deleted" in item:
            return OP_DELETE
        else:
            return OP_INDEX

    def download_function(self, drive_item, max_drive_item_age):
        # "@microsoft.graph.downloadUrl" is only used to tell whether the item has
        # downloadable content: the content itself is fetched with
        # client.download_drive_item. The URL is pre-authenticated and short-lived,
        # so it is removed to keep it out of the indexed document.
        has_download_url = "@microsoft.graph.downloadUrl" in drive_item
        drive_item.pop("@microsoft.graph.downloadUrl", None)

        if "deleted" in drive_item:
            # deleted drive items do not contain `name` property in the payload
            # so drive_item['id'] is used
            self._logger.debug(
                f"Not downloading the item id={drive_item['id']} because it has been deleted"
            )

            return None

        if "folder" in drive_item:
            self._logger.debug(f"Not downloading folder {drive_item['name']}")
            return None

        if not has_download_url:
            self._logger.debug(
                f'Not downloading file {drive_item["name"]}: field "@microsoft.graph.downloadUrl" is missing'
            )
            return None

        if not self.is_supported_format(drive_item["name"]):
            self._logger.debug(
                f"Not downloading file {drive_item['name']}: file type is not supported"
            )
            return None

        if "lastModifiedDateTime" not in drive_item:
            self._logger.debug(
                f'Not downloading file {drive_item["name"]}: field "lastModifiedDateTime" is missing'
            )
            return None

        modified_date = datetime.strptime(
            drive_item["lastModifiedDateTime"], TIMESTAMP_FORMAT
        )

        if max_drive_item_age and modified_date < naive_utcnow() - timedelta(
            days=max_drive_item_age
        ):
            self._logger.warning(
                f"Not downloading file {drive_item['name']}: last modified on {drive_item['lastModifiedDateTime']}"
            )

            return None
        elif (
            drive_item["size"] > MAX_DOCUMENT_SIZE
            and not self.configuration["use_text_extraction_service"]
        ):
            self._logger.warning(
                f"Not downloading file {drive_item['name']} of size {drive_item['size']}"
            )

            return None
        else:
            drive_item["_original_filename"] = drive_item.get("name", "")
            return partial(self.get_drive_item_content, drive_item)

    async def get_attachment_content(self, attachment, timestamp=None, doit=False):
        if not doit:
            return

        if not self.is_supported_format(attachment["_original_filename"]):
            self._logger.debug(
                f"Not downloading attachment {attachment['_original_filename']}: file type is not supported"
            )
            return

        # We don't know attachment sizes unfortunately, so cannot properly ignore them

        # Okay this gets weird.
        # There's no way to learn whether List Item Attachment changed or not
        # Response does not contain metadata on LastUpdated or any dates,
        # but along with that IDs for attachments are actually these attachments'
        # file names. So if someone creates a file text.txt with content "hello",
        # runs a sync, then deletes this file and creates again with different content,
        # the model returned from API will not change at all. It will have same ID,
        # same everything. But it will already be an absolutely new document.
        # Therefore every time we try to download the attachment we say that
        # it was just recently created so that framework would always re-download it.
        new_timestamp = naive_utcnow()

        doc = {
            "_id": attachment["odata.id"],
            "_timestamp": new_timestamp,
        }

        attached_file, body = await self._download_content(
            partial(self.client.download_attachment, attachment["odata.id"]),
            attachment["_original_filename"],
        )

        if attached_file:
            doc["_attachment"] = attached_file
        if body is not None:
            # accept empty strings for body
            doc["body"] = body

        return doc

    async def get_drive_item_content(self, drive_item, timestamp=None, doit=False):
        document_size = int(drive_item["size"])

        if not (doit and document_size):
            return

        if (
            document_size > MAX_DOCUMENT_SIZE
            and not self.configuration["use_text_extraction_service"]
        ):
            return

        doc = {
            "_id": drive_item["id"],
            "_timestamp": drive_item["lastModifiedDateTime"],
        }

        attached_file, body = await self._download_content(
            partial(
                self.client.download_drive_item,
                drive_item["parentReference"]["driveId"],
                drive_item["id"],
            ),
            drive_item["_original_filename"],
        )

        if attached_file:
            doc["_attachment"] = attached_file
        if body is not None:
            # accept empty strings for body
            doc["body"] = body

        return doc

    async def _download_content(self, download_func, original_filename):
        attachment = None
        body = None
        source_file_name = ""
        file_extension = os.path.splitext(original_filename)[-1].lower()

        try:
            async with NamedTemporaryFile(
                mode="wb", delete=False, suffix=file_extension, dir=self.download_dir
            ) as async_buffer:
                source_file_name = async_buffer.name

                # download_func should always be a partial with async_buffer as last argument that is not filled by the caller!
                # E.g. if download_func is download_drive_item(drive_id, item_id, async_buffer) then it
                # should be passed as partial(download_drive_item, drive_id, item_id)
                # This way async_buffer will be passed from here!!!
                await download_func(async_buffer)

            if self.configuration["use_text_extraction_service"]:
                body = ""
                if self.extraction_service._check_configured():
                    body = await self.extraction_service.extract_text(
                        source_file_name, original_filename
                    )
            else:
                await asyncio.to_thread(
                    convert_to_b64,
                    source=source_file_name,
                )
                async with aiofiles.open(
                    file=source_file_name, mode="r"
                ) as target_file:
                    attachment = (await target_file.read()).strip()
        finally:
            if source_file_name:
                await remove(str(source_file_name))

        return attachment, body

    async def ping(self):
        pass

    async def close(self):
        await self.client.close()
        if self.extraction_service is not None:
            await self.extraction_service._end_session()

    def advanced_rules_validators(self):
        return [SharepointOnlineAdvancedRulesValidator()]

    def is_supported_format(self, filename):
        if "." not in filename:
            return False

        attachment_extension = os.path.splitext(filename)
        if attachment_extension[-1].lower() in TIKA_SUPPORTED_FILETYPES:
            return True

        return False

    async def _access_control_for_member(self, member):
        """
        Helper function for converting a generic "member" into an access control list.
        "Member" here is loose, and intended to work with multiple SPO API responses.
        This function will asses if the referenced entity is actually a group,
        a reference to a group's owners, or an individual, and will act accordingly.
        :param member: The dict representing a generic SPO entity. May be a group or an individual
        :return: the access control list (ACL) for this "member"

        Detect when a member has the login name: c:0-.f|rolemanager|spo-grid-all-users.
        Map it to a standard identifier in _allow_access_control.
        """
        login_name = member.get("LoginName")

        # Handle "Everyone Except External Users" group
        if login_name and login_name.startswith(
            "c:0-.f|rolemanager|spo-grid-all-users"
        ):
            self._logger.debug(
                f"Detected 'Everyone Except External Users' group: '{member.get('Title')}'."
            )
            return ["group:EveryoneExceptExternalUsers"]

        # 'LoginName' looking like a group indicates a group
        is_group = (
            login_name.startswith("c:0o.c|federateddirectoryclaimprovider|")
            or login_name.startswith("c:0t.c|tenant|")
            if login_name
            else False
        )

        if is_group:
            self._logger.debug(f"Detected group '{member.get('Title')}'.")
            group_id = _get_login_name(login_name)
            return await self._access_control_for_group_id(group_id)
        else:
            return self._access_control_for_user(member)

    def _access_control_for_user(self, user):
        user_access_control = []

        user_principal_name = user.get(
            "UserPrincipalName", user.get("userPrincipalName")
        )
        login_name = _get_login_name(user.get("LoginName", user.get("loginName")))
        email = user.get("Email", user.get("mail"))
        user_id = user.get(
            "id"
        )  # not capital "Id", Sharepoint REST uses this for non-unique IDs like `1`

        if user_principal_name:
            user_access_control.append(_prefix_user(user_principal_name))

        if login_name:
            user_access_control.append(_prefix_user(login_name))

        if email:
            user_access_control.append(_prefix_email(email))

        if user_id:
            user_access_control.append(_prefix_user_id(user_id))

        return user_access_control

    async def _access_control_for_group_id(self, group_id):
        def is_group_owners_reference(potential_group_id):
            """
            Some group ids aren't actually group IDs, but are references to the _owners_ of a group.
            These special ids are suffixed with a `_o`.
            For example, `c:0o.c|federateddirectoryclaimprovider|97d055cf-5cdf-4e5e-b383-f01ed3a8844d_o` is not actually
            a reference to the group `97d055cf-5cdf-4e5e-b383-f01ed3a8844d`, but a reference to that group's owners.
            In fact, `97d055cf-5cdf-4e5e-b383-f01ed3a8844d_o` is not a valid group ID, and will return a 400 if requested
            in the groups API.
            :param potential_group_id: the identifier that may or may not be a valid group id
            :return: True if this is actually a reference to a group's owners.
            """
            return potential_group_id.endswith("_o")

        if is_group_owners_reference(group_id):
            real_group_id = group_id[0:-2]
            access_control = []
            async for owner in self.client.group_owners(real_group_id):
                access_control.extend(self._access_control_for_user(owner))
            return access_control
        else:
            return [_prefix_group(group_id)]
