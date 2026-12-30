#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import asyncio
from collections import Counter
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing
from functools import cached_property

import aiohttp
from aiohttp.client_exceptions import (
    ClientConnectionError,
    ClientPayloadError,
    ClientResponseError,
)
from connectors_sdk.logger import logger

from connectors.sources.outlook_cloud.constants import (
    CALENDAR_FIELDS,
    CALENDARS_PAGE_SIZE,
    CONTACT_FIELDS,
    CONTACTS_PAGE_SIZE,
    DEFAULT_MAIL_FOLDERS,
    DEFAULT_RETRY_SECONDS,
    DEFAULT_TASK_LIST,
    DISTRIBUTION_LIST_EXPAND,
    DISTRIBUTION_LIST_FIELDS,
    EVENT_FIELDS,
    EVENTS_PAGE_SIZE,
    EXCLUDED_WELL_KNOWN_FOLDERS,
    EXPAND_ATTACHMENTS,
    FOLDER_FIELDS,
    GRAPH_BASE_URL,
    GRAPH_HOST_URL,
    GRAPH_REQUEST_HEADERS,
    MAIL_OBJECT,
    MAIL_SEARCH_FOLDER_TYPE_NAME,
    MAILBOX_ACCESSIBLE,
    MAILBOX_MISSING,
    MAILBOX_OUT_OF_SCOPE,
    MAX_CONCURRENT_MAILBOXES,
    MESSAGE_FIELDS,
    MESSAGES_PAGE_SIZE,
    NETWORK_RETRY_SECONDS,
    REQUEST_TIMEOUT,
    RETRIES,
    RETRYABLE_STATUSES,
    TASK_LISTS_PAGE_SIZE,
    TASK_REQUEST_HEADERS,
    TASKS_PAGE_SIZE,
    USER_FIELDS,
    USERS_PAGE_SIZE,
)
from connectors.sources.shared.microsoft.graph import GraphAPIToken, PermissionsMissing
from connectors.utils import CancellableSleeps, url_encode

# Network faults that are worth another attempt, like the throttling statuses.
TRANSIENT_ERRORS = (ClientConnectionError, ClientPayloadError, asyncio.TimeoutError)


class NoAccessibleMailboxes(Exception):
    """Users were found, but none of them has a mailbox the application can read."""

    pass


class OutlookCloudClient:
    """Client for the Microsoft Graph calls made by the Outlook Cloud connector."""

    def __init__(self, configuration):
        self.configuration = configuration
        self._sleeps = CancellableSleeps()
        self._logger = logger
        # Mail folders read or skipped (403/404) since the last reset.
        self.mail_folder_stats = Counter()
        # Calendar listings skipped (403/404) since the last reset.
        self.calendar_stats = Counter()
        # Contact listings skipped (403/404) since the last reset.
        self.contact_stats = Counter()
        # Distribution list listings skipped (403/404) since the last reset.
        self.distribution_list_stats = Counter()
        # Users whose To Do tasks were refused (403/404), and tasks deleted before their
        # attachments were listed (`attachments_gone`), since the last reset.
        self.task_stats = Counter()

    def set_logger(self, logger_):
        self._logger = logger_

    @cached_property
    def session(self):
        return aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            raise_for_status=True,
        )

    @cached_property
    def _token(self):
        return GraphAPIToken(
            http_session=self.session,
            tenant_id=self.configuration["tenant_id"],
            tenant_name=None,
            client_id=self.configuration["client_id"],
            client_secret=self.configuration["client_secret"],
        )

    async def close(self):
        self._sleeps.cancel()
        if "session" in self.__dict__:
            await self.session.close()
            del self.session

    @staticmethod
    def _retry_delay(error, attempt):
        """Seconds to wait before retrying.

        Retry-After if Graph sent one. Otherwise a doubling default: 30 s for a Graph
        answer, 2 s for a network fault (nothing to wait for, the server did not answer).
        """
        try:
            return int(error.headers["Retry-After"])
        except (AttributeError, KeyError, TypeError, ValueError):
            pass
        first = (
            DEFAULT_RETRY_SECONDS
            if isinstance(error, ClientResponseError)
            else NETWORK_RETRY_SECONDS
        )
        return first * 2 ** (attempt - 1)

    async def _get(self, url, *, as_json=True, headers=None):
        """GET a Graph URL with retries. Returns JSON or raw bytes."""
        if not url.startswith(GRAPH_HOST_URL):
            msg = f"Refusing to send the Microsoft Graph access token to {url.split('?')[0]}"
            raise ValueError(msg)
        for attempt in range(1, RETRIES + 1):
            token = await self._token.get()
            request_headers = {"Authorization": f"Bearer {token}"} | (
                headers or GRAPH_REQUEST_HEADERS
            )
            try:
                async with self.session.get(url, headers=request_headers) as response:
                    if as_json:
                        return await response.json()
                    return await response.read()
            except ClientResponseError as error:
                if error.status == 401:
                    msg = "Microsoft Graph rejected the credentials (401). Check the tenant ID, client ID and client secret, and that admin consent is given."
                    raise PermissionsMissing(msg) from error
                if error.status not in RETRYABLE_STATUSES or attempt == RETRIES:
                    raise
                reason, delay = error.status, self._retry_delay(error, attempt)
            except TRANSIENT_ERRORS as error:
                if attempt == RETRIES:
                    raise
                reason, delay = type(error).__name__, self._retry_delay(error, attempt)

            self._logger.warning(
                f"Request to Microsoft Graph failed ({reason}). Retrying in {delay} seconds (attempt {attempt} of {RETRIES})."
            )
            await self._sleeps.sleep(delay)

    async def _get_json(self, url, headers=None):
        """GET a Graph URL. Throttling, temporary server errors and network faults are retried, then raised.

        Raises:
            ValueError: the URL is not on Microsoft Graph. The access token is never sent elsewhere,
                e.g. to a paging link (`@odata.nextLink`) that points to another host.
        """
        return await self._get(url, as_json=True, headers=headers)

    async def _get_bytes(self, url):
        return await self._get(url, as_json=False)

    async def _get_users_page(self, url):
        try:
            return await self._get_json(url)
        except ClientResponseError as error:
            if error.status == 403:
                msg = "Microsoft Graph refused to list users. Grant the application permission User.Read.All and give admin consent."
                raise PermissionsMissing(msg) from error
            raise

    async def ping(self):
        await self._get_users_page(f"{GRAPH_BASE_URL}/users?$top=1&$select=id")

    async def _get_user_pages(self):
        """Yield one list of enabled users per Graph page."""
        filter_ = url_encode("accountEnabled eq true")
        url = f"{GRAPH_BASE_URL}/users?$filter={filter_}&$select={','.join(USER_FIELDS)}&$top={USERS_PAGE_SIZE}"
        while url:
            page = await self._get_users_page(url)
            users = page.get("value")  # pyright: ignore[reportAttributeAccessIssue]
            if not isinstance(users, list):
                # A partial user list would make an access-control sync delete identities.
                msg = "unexpected users response"
                raise ValueError(msg)
            for user in users:
                user_id = user.get("id") if isinstance(user, dict) else None
                if not isinstance(user_id, str) or not user_id.strip():
                    # An unnamed user would be written under an empty `_id` and its real identity deleted.
                    msg = "unexpected users response: a user has no id"
                    raise ValueError(msg)
            yield users
            url = page.get("@odata.nextLink")  # pyright: ignore[reportAttributeAccessIssue]

    async def get_users(self):
        """Yield every enabled user (id, displayName, mail, jobTitle)."""
        async for users in self._get_user_pages():
            for user in users:
                yield user

    async def check_mailbox_access(self, user_id):
        """Probe a mailbox. Return MAILBOX_ACCESSIBLE, MAILBOX_OUT_OF_SCOPE (403) or MAILBOX_MISSING (404).

        Any other error is raised, never treated as a skip.
        """
        try:
            await self._get_json(
                f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders/inbox?$select=id"
            )
        except ClientResponseError as error:
            if error.status == 403:
                return MAILBOX_OUT_OF_SCOPE
            if error.status == 404:
                return MAILBOX_MISSING
            raise
        return MAILBOX_ACCESSIBLE

    async def get_accessible_mailboxes(self):
        """Yield the enabled users whose mailbox the application can read.

        Users without a mail address, without a mailbox, or outside the scope the
        admin granted are skipped. One summary is logged at the end.

        Raises:
            NoAccessibleMailboxes: no mailbox is readable, or no users were found. Without
                this a misconfigured scope would look like an empty, successful sync.
        """
        results = Counter()
        slots = asyncio.Semaphore(MAX_CONCURRENT_MAILBOXES)

        async def probe(user):
            if not user.get("mail"):
                return MAILBOX_MISSING
            async with slots:
                return await self.check_mailbox_access(user["id"])

        async for users in self._get_user_pages():
            # Let every probe finish, then raise the first failure: none is left running.
            statuses = await asyncio.gather(
                *(probe(user) for user in users), return_exceptions=True
            )
            for status in statuses:
                if isinstance(status, BaseException):
                    raise status
            for user, status in zip(users, statuses, strict=True):
                results[status] += 1
                if status == MAILBOX_ACCESSIBLE:
                    yield user

        self._logger.info(
            f"Mailboxes: {results[MAILBOX_ACCESSIBLE]} readable, "
            f"{results[MAILBOX_OUT_OF_SCOPE]} outside the granted scope, "
            f"{results[MAILBOX_MISSING]} without a mailbox."
        )

        if not results[MAILBOX_ACCESSIBLE]:
            raise NoAccessibleMailboxes(self._no_mailbox_message(results))

    @staticmethod
    def _no_mailbox_message(results):
        """Explain why no mailbox is readable. Failing here keeps an empty result from wiping the index."""
        if not results.total():
            return (
                "Microsoft Graph returned no enabled users. Check that User.Read.All has admin consent "
                "and that the tenant has enabled users."
            )
        message = (
            f"Microsoft Graph returned {results.total()} users, but none has a mailbox this application can read "
            f"({results[MAILBOX_OUT_OF_SCOPE]} outside the granted scope, {results[MAILBOX_MISSING]} without a mailbox). "
        )
        if results[MAILBOX_OUT_OF_SCOPE]:
            return (
                message
                + "Check that Mail.Read is granted and that the Exchange scope includes the mailboxes. "
                "Changes to Exchange role assignments can take 30 minutes to 2 hours to apply."
            )
        return (
            message
            + "Check that the users have an email address and an Exchange Online mailbox."
        )

    async def _resolve_well_known_folder_id(self, user_id, well_known_name):
        """Id of a well-known folder, or None when the mailbox has no such folder (404).

        Any other error is raised: a folder that cannot be identified must not be
        guessed to be a user folder.
        """
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders/{well_known_name}?$select=id"
        )
        try:
            payload = await self._get_json(url)
        except ClientResponseError as error:
            if error.status == 404:
                return None
            raise
        folder_id = payload.get("id")  # pyright: ignore[reportAttributeAccessIssue]
        return folder_id if isinstance(folder_id, str) and folder_id else None

    async def _resolve_well_known_folder_ids(self, user_id, well_known_names):
        ids = set()
        for well_known_name in sorted(well_known_names):
            folder_id = await self._resolve_well_known_folder_id(
                user_id, well_known_name
            )
            if folder_id:
                ids.add(folder_id)
        return ids

    def _skip_folder(self, user_id, folder_label, error):
        self.mail_folder_stats["skipped"] += 1
        self._logger.warning(
            f"Could not read mail folder {folder_label!r} for user {user_id}, skipping: "
            f"{error.__class__.__name__} ({error.status})."
        )

    async def _get_page_or_skip(self, url, user_id, folder_label):
        """GET one page of a folder listing. Return None if the folder is gone or denied (404, 403).

        Applies to every page, not only the first: a folder can be removed between two pages.
        Any other error is raised.
        """
        try:
            return await self._get_json(url)
        except ClientResponseError as error:
            if error.status in (403, 404):
                self._skip_folder(user_id, folder_label, error)
                return None
            raise

    async def get_messages(
        self, user_id, folder_segment, mail_type
    ) -> AsyncIterator[dict]:
        """Yield the Graph messages of a folder, given as a well-known name or a folder id."""
        folder_label = mail_type.get("folder_name") or mail_type["constant"]
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders/{url_encode(folder_segment)}/messages"
            f"?$select={','.join(MESSAGE_FIELDS)}&$expand={EXPAND_ATTACHMENTS}&$top={MESSAGES_PAGE_SIZE}"
        )
        page = await self._get_page_or_skip(url, user_id, folder_label)
        if page is not None:
            self.mail_folder_stats["read"] += 1
        while page is not None:
            for message in page.get("value") or []:  # pyright: ignore[reportAttributeAccessIssue]
                yield message
            url = page.get("@odata.nextLink")  # pyright: ignore[reportAttributeAccessIssue]
            if not url:
                return
            page = await self._get_page_or_skip(url, user_id, folder_label)

    async def get_raw_message(self, user_id, message_id):
        """The raw MIME of a message."""
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/messages/{url_encode(message_id)}/$value"
        )
        return await self._get_bytes(url)

    async def _list_folders(self, url, user_id, folder_label):
        """Every folder of a listing. A listing that fails with 403/404 ends there (logged)."""
        folders = []
        while url:
            page = await self._get_page_or_skip(url, user_id, folder_label)
            if page is None:
                break
            folders.extend(page.get("value") or [])  # pyright: ignore[reportAttributeAccessIssue]
            url = page.get("@odata.nextLink")  # pyright: ignore[reportAttributeAccessIssue]
        return folders

    async def _walk_folders(
        self, user_id, folders, excluded_ids, seen_ids
    ) -> AsyncIterator[dict]:
        """Yield the user mail folders of a folder listing, depth first.

        Excluded folders (system folders, search folders) are dropped with their whole
        subtree. Folders in `seen_ids` (the default ones) are not yielded again, but
        their subfolders are user mail and are visited.
        """
        for folder in folders:
            folder_id = folder.get("id")
            if (
                not folder_id
                or folder_id in excluded_ids
                or MAIL_SEARCH_FOLDER_TYPE_NAME in (folder.get("@odata.type") or "")
            ):
                continue
            if folder_id not in seen_ids:
                seen_ids.add(folder_id)
                yield {
                    "folder_id": folder_id,
                    "mail_type": {
                        "constant": MAIL_OBJECT,
                        "folder_name": folder.get("displayName") or "unknown",
                    },
                }
            if folder.get("childFolderCount") == 0:
                continue
            children = await self._list_folders(
                f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders/{url_encode(folder_id)}"
                f"/childFolders?$select={','.join(FOLDER_FIELDS)}&$top=100",
                user_id,
                folder.get("displayName") or folder_id,
            )
            async for entry in self._walk_folders(
                user_id, children, excluded_ids, seen_ids
            ):
                yield entry

    async def get_additional_mail_folders(self, user_id) -> AsyncIterator[dict]:
        """Yield the user mail folders that are not Inbox, Sent, Junk or Archive.

        Used by sync_all_mail_folders. Graph does not say which folder is a system
        folder, so the well-known ones are resolved to ids first. If that is refused,
        nothing is yielded: indexing Deleted Items or Drafts as mail would be worse
        than missing the extra folders.
        """
        try:
            excluded_ids = await self._resolve_well_known_folder_ids(
                user_id, EXCLUDED_WELL_KNOWN_FOLDERS
            )
            default_ids = await self._resolve_well_known_folder_ids(
                user_id, [entry["well_known"] for entry in DEFAULT_MAIL_FOLDERS]
            )
        except ClientResponseError as error:
            if error.status == 403:
                self._skip_folder(user_id, "additional mail folders", error)
                return
            raise

        roots = await self._list_folders(
            f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders?$select={','.join(FOLDER_FIELDS)}&$top=100",
            user_id,
            "mail folders",
        )
        async for entry in self._walk_folders(
            user_id, roots, excluded_ids, set(default_ids)
        ):
            yield entry

    async def _get_calendar_pages(self, url, user_id, label):
        """Yield listing pages. 403/404 is logged and ends the listing; other errors are raised."""
        while url:
            try:
                page = await self._get_json(url)
            except ClientResponseError as error:
                if error.status not in (403, 404):
                    raise
                self.calendar_stats["skipped"] += 1
                self._logger.warning(
                    f"Could not read {label} for user {user_id}, skipping: "
                    f"{error.__class__.__name__} ({error.status})."
                )
                return
            yield page
            url = page.get("@odata.nextLink")  # pyright: ignore[reportAttributeAccessIssue]

    async def get_events(self, user_id, calendar=None) -> AsyncIterator[dict]:
        """Yield events of the default calendar, or of `calendar`. Series are not expanded."""
        if calendar is None:
            calendar_path, label = "calendar", "the default calendar"
        else:
            calendar_path = f"calendars/{url_encode(calendar['id'])}"
            label = f"calendar {calendar.get('name')!r}"
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/{calendar_path}/events"
            f"?$select={','.join(EVENT_FIELDS)}&$expand={EXPAND_ATTACHMENTS}&$top={EVENTS_PAGE_SIZE}"
        )
        async for page in self._get_calendar_pages(url, user_id, label):
            for event in page.get("value") or []:  # pyright: ignore[reportAttributeAccessIssue]
                yield event

    async def get_child_calendars(self, user) -> AsyncIterator[dict]:
        """Yield non-default calendars owned by the user. Shared-in calendars are skipped."""
        mail = user["mail"].lower()
        url = (
            f"{GRAPH_BASE_URL}/users/{user['id']}/calendars"
            f"?$select={','.join(CALENDAR_FIELDS)}&$top={CALENDARS_PAGE_SIZE}"
        )
        async for page in self._get_calendar_pages(url, user["id"], "calendars"):
            for calendar in page.get("value") or []:  # pyright: ignore[reportAttributeAccessIssue]
                owner = ((calendar.get("owner") or {}).get("address") or "").lower()
                if not calendar.get("isDefaultCalendar") and owner == mail:
                    yield calendar

    async def _get_user_listing(
        self, url, user_id, name, stats, headers=None
    ) -> AsyncGenerator[dict, None]:
        """Yield the `value` items of every page of a per-user listing.

        A 403/404 on the first page is counted in `stats` and skips the listing. An error
        on a later page is never skipped: a partial list would delete the rest on a full sync.

        Raises:
            ValueError: a page has no list in `value`.
        """
        first_page = True
        while url:
            try:
                page = await self._get_json(url, headers=headers)
            except ClientResponseError as error:
                if error.status not in (403, 404) or not first_page:
                    raise
                stats["skipped"] += 1
                self._logger.debug(
                    f"Could not read {name} for user {user_id}, skipping: "
                    f"{error.__class__.__name__} ({error.status})."
                )
                return
            first_page = False
            items = page.get("value")  # pyright: ignore[reportAttributeAccessIssue]
            if not isinstance(items, list):
                msg = f"unexpected {name} response"
                raise ValueError(msg)
            for item in items:
                yield item
            url = page.get("@odata.nextLink")  # pyright: ignore[reportAttributeAccessIssue]

    async def get_contacts(self, user_id) -> AsyncIterator[dict]:
        """Yield the contacts of the default contacts folder. 403/404 is logged and skips them."""
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/contacts"
            f"?$select={','.join(CONTACT_FIELDS)}&$top={CONTACTS_PAGE_SIZE}"
        )
        async for contact in self._get_user_listing(
            url, user_id, "contacts", self.contact_stats
        ):
            yield contact

    async def get_distribution_lists(self, user_id) -> AsyncIterator[dict]:
        """Yield the personal distribution lists, members included. 403/404 on the first page skips them."""
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/distributionLists"
            f"?$select={','.join(DISTRIBUTION_LIST_FIELDS)}&$expand={DISTRIBUTION_LIST_EXPAND}"
        )
        async for distribution_list in self._get_user_listing(
            url, user_id, "distribution lists", self.distribution_list_stats
        ):
            yield distribution_list

    async def get_tasks(self, user_id) -> AsyncIterator[dict]:
        """Yield the tasks of the default To Do list. A user without it, or without access, has none."""
        lists_url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/todo/lists?$top={TASK_LISTS_PAGE_SIZE}"
        )
        list_id = None
        async with aclosing(
            self._get_user_listing(
                lists_url,
                user_id,
                "To Do lists",
                self.task_stats,
                headers=TASK_REQUEST_HEADERS,
            )
        ) as task_lists:
            async for task_list in task_lists:
                if task_list.get("wellknownListName") == DEFAULT_TASK_LIST:
                    list_id = task_list.get("id")
                    break
        if not list_id:
            return
        tasks_url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/todo/lists/{url_encode(list_id)}/tasks"
            f"?$top={TASKS_PAGE_SIZE}"
        )
        async for task in self._get_user_listing(
            tasks_url,
            user_id,
            "To Do tasks",
            self.task_stats,
            headers=TASK_REQUEST_HEADERS,
        ):
            task["_list_id"] = list_id
            yield task

    async def get_task_attachments(
        self, user_id, list_id, task_id
    ) -> AsyncIterator[dict]:
        """Yield the attachment metadata of a task (taskFileAttachment, ...).

        Raises:
            ValueError: a page has no list in `value`.
        """
        url = (
            f"{GRAPH_BASE_URL}/users/{user_id}/todo/lists/{url_encode(list_id)}"
            f"/tasks/{url_encode(task_id)}/attachments"
        )
        first_page = True
        while url:
            try:
                page = await self._get_json(url, headers=TASK_REQUEST_HEADERS)
            except ClientResponseError as error:
                # The task can be deleted between its listing and this call. Not a To Do permission gap.
                if error.status == 404 and first_page:
                    self.task_stats["attachments_gone"] += 1
                    self._logger.info(f"Task {task_id} is gone, no attachments.")
                    return
                raise
            first_page = False
            attachments = page.get("value")  # pyright: ignore[reportAttributeAccessIssue]
            if not isinstance(attachments, list):
                # A page without a list must not look like "no attachments": a full sync would delete them.
                msg = "unexpected task attachments response"
                raise ValueError(msg)
            for attachment in attachments:
                yield attachment
            url = page.get("@odata.nextLink")  # pyright: ignore[reportAttributeAccessIssue]

    async def get_attachment_content(self, url):
        """The raw bytes of an attachment. None if it is gone (404)."""
        try:
            return await self._get_bytes(url)
        except ClientResponseError as error:
            if error.status == 404:
                return None
            raise
