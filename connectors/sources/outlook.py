#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Microsoft Outlook source module is responsible to fetch documents from Outlook server or cloud platforms."""

import asyncio
import ssl
from contextlib import aclosing
from copy import copy
from datetime import date
from functools import cached_property, partial
from itertools import islice

import aiohttp
import exchangelib
import requests.adapters
from exchangelib import (
    IMPERSONATION,
    OAUTH2,
    UTC,
    Account,
    Configuration,
    Credentials,
    FaultTolerance,
    Identity,
    OAuth2Credentials,
)
from exchangelib.attachments import FileAttachment
from exchangelib.errors import (
    ErrorAccessDenied,
    ErrorFolderNotFound,
    ErrorMailboxStoreUnavailable,
    ErrorManagedFolderNotFound,
    ErrorNonExistentMailbox,
    ErrorNonPrimarySmtpAddress,
    TransportError,
)
from exchangelib.folders import (
    AllCategorizedItems,
    AllContacts,
    AllItems,
    AllPersonMetadata,
    BaseFolder,
    Calendar,
    CommonViews,
    Conflicts,
    Contacts,
    ConversationHistory,
    ConversationSettings,
    DeletedItems,
    Directory,
    Drafts,
    Favorites,
    Files,
    FromFavoriteSenders,
    IMContactList,
    Inbox,
    Journal,
    JunkEmail,
    LocalFailures,
    Messages,
    MsgFolderRoot,
    MyContacts,
    Notes,
    Outbox,
    QuarantinedEmail,
    QuickContacts,
    RecipientCache,
    RecoverableItemsDeletions,
    RecoverableItemsPurges,
    RecoverableItemsRoot,
    RecoverableItemsVersions,
    RSSFeeds,
    SearchFolders,
    SentItems,
    ServerFailures,
    Sharing,
    Shortcuts,
    Signal,
    SmsAndChatsSync,
    SpoolerQueue,
    SyncIssues,
    System,
    Tasks,
    Views,
    WorkingSet,
)
from exchangelib.items import (
    CalendarItem,
    Contact,
    DistributionList,
    Item,
    MeetingCancellation,
    MeetingRequest,
    MeetingResponse,
    Message,
    Task,
)
from exchangelib.protocol import BaseProtocol, NoVerifyHTTPAdapter
from ldap3 import SAFE_SYNC, Connection, Server
from ldap3.core.results import RESULT_REFERRAL, RESULT_SUCCESS

from connectors.access_control import (
    ACCESS_CONTROL,
    es_access_control_query,
    prefix_identity,
)
from connectors.logger import logger
from connectors.source import BaseDataSource, ConfigurableFieldValueError
from connectors.utils import (
    CancellableSleeps,
    RetryStrategy,
    get_pem_format,
    hash_id,
    html_to_text,
    iso_utc,
    retryable,
    time_to_sleep_between_retries,
    url_encode,
)

RETRIES = 3
RETRY_INTERVAL = 2

QUEUE_MEM_SIZE = 5 * 1024 * 1024  # Size in Megabytes

OUTLOOK_SERVER = "outlook_server"
OUTLOOK_CLOUD = "outlook_cloud"
API_SCOPE = "https://graph.microsoft.com/.default"
EWS_ENDPOINT = "https://outlook.office365.com/EWS/Exchange.asmx"
TOP = 999

INBOX_MAIL_OBJECT = "Inbox Mails"
SENT_MAIL_OBJECT = "Sent Mails"
JUNK_MAIL_OBJECT = "Junk Mails"
ARCHIVE_MAIL_OBJECT = "Archive Mails"
MAIL_OBJECT = "Mail"
MAIL_ATTACHMENT = "Mail Attachment"
TASK_ATTACHMENT = "Task Attachment"
CALENDAR_ATTACHMENT = "Calendar Attachment"

SEARCH_FILTER_FOR_NORMAL_USERS = (
    "(&(objectCategory=person)(objectClass=user)(givenName=*))"
)
SEARCH_FILTER_FOR_ADMIN = "(&(objectClass=person)(|(cn=*admin*)(cn=*normal*)))"

MAIL_TYPES = [
    {
        "folder": "inbox",
        "constant": INBOX_MAIL_OBJECT,
    },
    {
        "folder": "sent",
        "constant": SENT_MAIL_OBJECT,
    },
    {
        "folder": "junk",
        "constant": JUNK_MAIL_OBJECT,
    },
    {
        "folder": "archive",
        "constant": ARCHIVE_MAIL_OBJECT,
    },
]

MAIL_FIELDS = [
    "sender",
    "to_recipients",
    "cc_recipients",
    "bcc_recipients",
    "last_modified_time",
    "subject",
    "importance",
    "categories",
    "body",
    "has_attachments",
    "attachments",
]
CONTACT_FIELDS = [
    "email_addresses",
    "phone_numbers",
    "last_modified_time",
    "display_name",
    "company_name",
    "birthday",
]
DISTRIBUTION_LIST_FIELDS = [
    "last_modified_time",
    "display_name",
    "members",
]
# Contacts folder holds both item types, so query the union of their fields.
CONTACT_FOLDER_FIELDS = list(dict.fromkeys(CONTACT_FIELDS + DISTRIBUTION_LIST_FIELDS))
TASK_FIELDS = [
    "last_modified_time",
    "due_date",
    "complete_date",
    "subject",
    "status",
    "owner",
    "start_date",
    "text_body",
    "companies",
    "categories",
    "importance",
    "has_attachments",
    "attachments",
]
CALENDAR_FIELDS = [
    "required_attendees",
    "type",
    "recurrence",
    "last_modified_time",
    "subject",
    "start",
    "end",
    "location",
    "organizer",
    "body",
    "has_attachments",
    "attachments",
]

END_SIGNAL = "FINISHED"

# Folder-absent faults: skip the folder, keep syncing. Access denied is left to
# propagate, so get_docs skips the whole mailbox instead of indexing it partly.
FOLDER_SKIP_ERRORS = (ErrorFolderNotFound, ErrorManagedFolderNotFound)
# Extra folders are opt-in and best effort, so any per-folder EWS fault skips
# them. TransportError is the base class of those faults.
EXTRA_MAIL_FOLDER_ERRORS = (TransportError,)

# Items read per worker-thread call; matches exchangelib's GetItem chunk size.
FOLDER_ITEMS_BATCH_SIZE = 100

# Already synced with their own document type. Matched by class, not id: a
# folder the mailbox denies GetFolder on resolves with id=None, and re-indexing
# it here would overwrite those documents with the generic `Mail` type.
DEFAULT_MAIL_FOLDERS = (Inbox, JunkEmail, SentItems)

# Mail-capable but not user mail. Search folders alias items already indexed
# under their real folder, so they would overwrite those documents.
NON_USER_MAIL_FOLDERS = (
    AllCategorizedItems,
    AllContacts,
    AllItems,
    AllPersonMetadata,
    CommonViews,
    Conflicts,
    ConversationHistory,
    ConversationSettings,
    DeletedItems,
    Directory,
    Drafts,
    Favorites,
    Files,
    FromFavoriteSenders,
    IMContactList,
    Journal,
    LocalFailures,
    MyContacts,
    Notes,
    Outbox,
    QuarantinedEmail,
    QuickContacts,
    RecipientCache,
    RecoverableItemsDeletions,
    RecoverableItemsPurges,
    RecoverableItemsRoot,
    RecoverableItemsVersions,
    RSSFeeds,
    SearchFolders,
    ServerFailures,
    Sharing,
    Shortcuts,
    Signal,
    SmsAndChatsSync,
    SpoolerQueue,
    SyncIssues,
    System,
    Views,
    WorkingSet,
)


def _folder_sync_id(folder):
    # None for a folder the mailbox denies GetFolder on.
    return getattr(folder, "id", None)


def _parent_folder_sync_id(folder):
    parent = getattr(folder, "parent_folder_id", None)
    if parent is None:
        return None
    return getattr(parent, "id", parent)


def _is_non_user_mail_folder(folder):
    return isinstance(folder, NON_USER_MAIL_FOLDERS)


def _open_folder_items(folder, fields):
    return iter(folder.all().only(*fields))


def _next_folder_items(items, batch_size):
    """Read up to batch_size items. Return (batch, error).

    An error raised midway is returned, not raised, so the items read before
    it are not lost.
    """
    batch = []
    try:
        for item in islice(items, batch_size):
            batch.append(item)
    except Exception as error:
        return batch, error
    return batch, None


async def _iter_folder_items(folder, fields, batch_size=FOLDER_ITEMS_BATCH_SIZE):
    """Yield folder items a batch at a time, reading each batch off the event loop.

    Only one batch is held in memory: listing a whole folder keeps every
    item, MIME content included, alive until the folder is done.

    Items read before an error are yielded first, then the error is raised.
    ErrorMailboxStoreUnavailable restarts the folder read after a backoff.
    Items yielded before the restart are yielded again; the sink upserts them
    by id.
    """
    retry = 1
    items = None
    while True:
        try:
            if items is None:
                items = await asyncio.to_thread(_open_folder_items, folder, fields)
            batch, error = await asyncio.to_thread(
                _next_folder_items, items, batch_size
            )
        except ErrorMailboxStoreUnavailable as store_error:
            batch, error = [], store_error

        finished = not batch and error is None
        item = None
        for item in batch:
            yield item
        # Drop the batch before reading the next one, or both stay alive.
        batch = item = None

        if finished:
            return
        if error is None:
            continue
        if not isinstance(error, ErrorMailboxStoreUnavailable):
            raise error
        if retry >= RETRIES:
            raise error
        logger.warning(
            "Mailbox store unavailable while reading folder %s; retrying (%s of %s).",
            getattr(folder, "name", "unknown"),
            retry,
            RETRIES,
        )
        await asyncio.sleep(
            time_to_sleep_between_retries(
                RetryStrategy.EXPONENTIAL_BACKOFF, RETRY_INTERVAL, retry
            )
        )
        retry += 1
        items = None


def _is_mail_folder(folder):
    if isinstance(folder, (Calendar, Contacts, Tasks, MsgFolderRoot)):
        return False
    if _is_non_user_mail_folder(folder):
        return False
    supported = getattr(folder, "supported_item_models", None)
    if not supported:
        return False
    return Message in supported


def _discover_additional_mail_folders(msg_folder_root, synced_folder_ids):
    additional = []
    # walk() is pre-order, so pruning by parent id drops whole subtrees.
    # Default folders are skipped unpruned: their subfolders are user mail.
    pruned_folder_ids = set()
    for folder in msg_folder_root.walk():
        sync_id = _folder_sync_id(folder)
        parent_id = _parent_folder_sync_id(folder)
        if _is_non_user_mail_folder(folder) or (
            parent_id is not None and parent_id in pruned_folder_ids
        ):
            if sync_id is not None:
                pruned_folder_ids.add(sync_id)
            continue
        # Skipped, not pruned: subfolders of a default folder are user mail.
        if isinstance(folder, DEFAULT_MAIL_FOLDERS):
            continue
        if not _is_mail_folder(folder):
            continue
        if sync_id is not None and sync_id in synced_folder_ids:
            continue
        additional.append(folder)
    return additional


# exchangelib raises ValueError on unrecognised item tags (e.g. a stray
# EndTimeZone). Degrade to Item so the sync continues; folder allowlists skip it.
_reported_unexpected_item_tags = set()


@classmethod
def _tolerant_item_model_from_tag(cls, tag):
    try:
        return cls.ITEM_MODEL_MAP[tag]
    except KeyError:
        if tag not in _reported_unexpected_item_tags:
            _reported_unexpected_item_tags.add(tag)
            logger.warning(f"Unexpected EWS item tag {tag}; skipping")
        return Item


BaseFolder.item_model_from_tag = _tolerant_item_model_from_tag  # pyright: ignore[reportAttributeAccessIssue]

# Item types each formatter can render; a test keeps them in sync with exchangelib.
MAIL_ITEM_TYPES = (Message, MeetingRequest, MeetingResponse, MeetingCancellation)
CALENDAR_ITEM_TYPES = (CalendarItem,)
TASK_ITEM_TYPES = (Task,)


def ews_format_to_datetime(source_datetime, timezone):
    """Change datetime format to user account timezone
    Args:
        datetime: Datetime in UTC format
        timezone: User account timezone
    Returns:
        Datetime: Date format as user account timezone
    """
    if isinstance(source_datetime, exchangelib.ewsdatetime.EWSDateTime) and isinstance(
        timezone, exchangelib.ewsdatetime.EWSTimeZone
    ):
        return (source_datetime.astimezone(timezone)).strftime("%Y-%m-%dT%H:%M:%SZ")
    elif isinstance(source_datetime, exchangelib.ewsdatetime.EWSDate) or isinstance(
        source_datetime, date
    ):
        return source_datetime.strftime("%Y-%m-%d")
    else:
        return source_datetime


def _prefix_email(email):
    # Access control documents and content documents both route addresses
    # through here. DLS compares them with a case-sensitive terms query, and a
    # mailbox's primary SMTP address does not always match the directory's
    # casing, so normalise in the one place both sides share.
    return prefix_identity("email", email.lower() if email else email)


def _prefix_display_name(user):
    return prefix_identity("name", user)


def _prefix_user_id(user_id):
    return prefix_identity("user_id", user_id)


def _prefix_job(job_title):
    return prefix_identity("job_title", job_title)


def _mailbox_access_control(account):
    """Identities allowed to read everything in a mailbox.

    These have to stay in the same dialect as the identities granted by
    `_user_access_control_doc`: DLS matches the two with a terms query, so an
    address stored here unprefixed is invisible to every user.
    """
    return [_prefix_email(account.primary_smtp_address)]


class TokenFetchFailed(Exception):
    """Exception class to notify that connector was unable to fetch authentication token from Graph API"""

    pass


class UsersFetchFailed(Exception):
    """Exception class to notify that connector was unable to fetch users from Active Directory"""

    pass


class UnauthorizedException(Exception):
    """Exception class unauthorized calls"""

    pass


class Forbidden(Exception):
    pass


class NotFound(Exception):
    pass


class SSLCertificateError(Exception):
    """Raised when SSL is enabled but the CA certificate is missing or unusable."""

    pass


def _extract_ldap_mail(attributes):
    mail = attributes.get("mail")
    if isinstance(mail, list):
        mail = mail[0] if mail else None
    if not mail:
        return None
    return mail


class InMemoryCAAdapter(requests.adapters.HTTPAdapter):
    """HTTP adapter that verifies Exchange server TLS using an in-memory CA."""

    ssl_context: ssl.SSLContext | None = None

    def init_poolmanager(self, *args, **kwargs):
        ssl_context = type(self).ssl_context
        if ssl_context is not None:
            kwargs["ssl_context"] = ssl_context
        return super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, *args, **kwargs):
        ssl_context = type(self).ssl_context
        if ssl_context is not None:
            kwargs["ssl_context"] = ssl_context
        return super().proxy_manager_for(*args, **kwargs)


LDAP_PAGE_SIZE = 1000
PAGED_RESULTS_CONTROL_OID = "1.2.840.113556.1.4.319"


class ExchangeUsers:
    """Fetch users from Exchange Active Directory"""

    def __init__(
        self, ad_server, domain, exchange_server, user, password, ssl_enabled, ssl_ca
    ):
        self.ad_server = Server(host=ad_server)
        self.domain = domain
        self.exchange_server = exchange_server
        self.user = user
        self.password = password
        self.ssl_enabled = ssl_enabled
        self.ssl_ca = ssl_ca

    def _create_ldap_connection(self):
        return Connection(
            server=self.ad_server,
            user=self.user,
            password=self.password,
            client_strategy=SAFE_SYNC,
            auto_bind=True,  # pyright: ignore
        )

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
        skipped_exceptions=[UsersFetchFailed],
    )
    def _ldap_search(self, search_query, search_filter):
        connection = self._create_ldap_connection()
        try:
            users = []
            cookie = None
            while True:
                has_value, result, response, _ = connection.search(
                    search_query,
                    search_filter,
                    attributes=["mail"],
                    paged_size=LDAP_PAGE_SIZE,
                    paged_cookie=cookie,
                )
                result = result or {}

                failed = result.get("result", RESULT_SUCCESS) not in (
                    RESULT_SUCCESS,
                    RESULT_REFERRAL,
                )
                if failed or not (has_value or users):
                    msg = "Error while fetching users from Exchange Active Directory."
                    raise UsersFetchFailed(msg)

                users.extend(response)
                paged_control = result.get("controls", {}).get(
                    PAGED_RESULTS_CONTROL_OID, {}
                )
                cookie = paged_control.get("value", {}).get("cookie")
                if not cookie:
                    return users
        finally:
            try:
                connection.unbind()
            except Exception as exc:
                logger.debug("Failed to unbind LDAP connection: %s", exc)

    async def close(self):
        pass

    def _fetch_normal_users(self, search_query):
        try:
            for user in self._ldap_search(search_query, SEARCH_FILTER_FOR_NORMAL_USERS):
                yield user
        except UsersFetchFailed:
            raise
        except Exception as e:
            msg = f"Something went wrong while fetching users. Error: {e}"
            raise UsersFetchFailed(msg) from e

    def _fetch_admin_users(self, search_query):
        try:
            for user in self._ldap_search(search_query, SEARCH_FILTER_FOR_ADMIN):
                yield user
        except UsersFetchFailed:
            raise
        except Exception as e:
            msg = f"Something went wrong while fetching users. Error: {e}"
            raise UsersFetchFailed(msg) from e

    async def get_users(self):
        ldap_domain_name_list = ["DC=" + domain for domain in self.domain.split(".")]
        search_query = ",".join(ldap_domain_name_list)

        for user in self._fetch_normal_users(search_query=search_query):
            yield user

        for user in self._fetch_admin_users(search_query=search_query):
            yield user

    async def get_user_accounts(self):
        # exchangelib applies HTTP_ADAPTER_CLS (and our CA context) process-wide;
        # safe because each connector uses a single CA.
        if self.ssl_enabled:
            # Fail loudly on a missing/unusable CA instead of silently using an
            # unverified or system-CA connection.
            if not self.ssl_ca:
                msg = (
                    "SSL is enabled for the Exchange server but no CA "
                    "certificate was provided. Provide a valid PEM-encoded "
                    "certificate."
                )
                raise SSLCertificateError(msg)
            try:
                InMemoryCAAdapter.ssl_context = ssl.create_default_context(
                    cadata=self.ssl_ca
                )
            except (ssl.SSLError, ValueError) as exception:
                msg = (
                    "SSL is enabled for the Exchange server but the configured "
                    "CA certificate could not be loaded. Provide a valid "
                    "PEM-encoded certificate."
                )
                raise SSLCertificateError(msg) from exception
            BaseProtocol.HTTP_ADAPTER_CLS = InMemoryCAAdapter
        else:
            BaseProtocol.HTTP_ADAPTER_CLS = NoVerifyHTTPAdapter

        credentials = Credentials(
            username=self.user,
            password=self.password,
        )
        configuration = Configuration(
            credentials=credentials,
            server=self.exchange_server,
            retry_policy=FaultTolerance(max_wait=120),
        )

        async for user in self.get_users():
            if "searchResRef" in user.get("type", ""):
                continue

            mail = _extract_ldap_mail(user.get("attributes", {}))
            if mail is None:
                logger.warning(
                    "Skipping Active Directory user without a valid mail attribute: "
                    f"{user.get('dn', 'unknown')}"
                )
                continue

            user_account = Account(
                primary_smtp_address=mail,
                config=configuration,
                access_type=IMPERSONATION,
            )
            yield user_account


class Office365Users:
    """Fetch users from Office365 Active Directory"""

    def __init__(self, client_id, client_secret, tenant_id):
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret

    @cached_property
    def _get_session(self):
        return aiohttp.ClientSession(raise_for_status=True)

    async def close(self):
        await self._get_session.close()
        del self._get_session

    def _check_errors(self, response):
        match response.status:
            case 400:
                msg = "Found invalid tenant id or client id value"
                raise UnauthorizedException(msg)
            case 401:
                msg = "Found invalid client secret value"
                raise UnauthorizedException(msg)
            case 403:
                msg = f"Missing permission or something went wrong. Error: {response}"
                raise Forbidden(msg)
            case 404:
                msg = f"Resource Not Found. Error: {response}"
                raise NotFound(msg)
            case _:
                raise

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
        skipped_exceptions=UnauthorizedException,
    )
    async def _fetch_token(self):
        try:
            async with self._get_session.post(
                url=f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                    "scope": API_SCOPE,
                },
            ) as response:
                token_response = await response.json()
                return token_response["access_token"]
        except Exception as exception:
            self._check_errors(response=exception)

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def _fetch_users_page(self, url):
        # Retry one page at a time: retrying the whole generator would start over
        # from the first page and yield the users already synced again. A fresh
        # token per page also keeps a long sync from paging with an expired token.
        access_token = await self._fetch_token()
        async with self._get_session.get(
            url=url,
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json",
            },
        ) as response:
            return await response.json()

    async def get_users(self):
        filter_ = url_encode("accountEnabled eq true")
        url = f"https://graph.microsoft.com/v1.0/users?$top={TOP}&$filter={filter_}"
        while url is not None:
            json_response = await self._fetch_users_page(url)
            yield json_response
            url = json_response.get("@odata.nextLink")

    async def get_user_accounts(self):
        async for users in self.get_users():
            for user in users.get("value", []):
                mail = user.get("mail")
                if mail is None:
                    continue

                credentials = OAuth2Credentials(
                    client_id=self.client_id,
                    tenant_id=self.tenant_id,
                    client_secret=self.client_secret,
                    identity=Identity(primary_smtp_address=mail),
                )
                configuration = Configuration(
                    credentials=credentials,
                    auth_type=OAUTH2,
                    service_endpoint=EWS_ENDPOINT,
                    retry_policy=FaultTolerance(max_wait=120),
                )
                user_account = Account(
                    primary_smtp_address=mail,
                    config=configuration,
                    autodiscover=False,
                    access_type=IMPERSONATION,
                )
                yield user_account


class OutlookDocFormatter:
    """Format Outlook object documents to Elasticsearch document"""

    @staticmethod
    def _calendar_meeting_type(calendar):
        if calendar.type == "Single":
            return "Single"
        if calendar.recurrence and calendar.recurrence.pattern:
            return f"Recurring {calendar.recurrence.pattern}"
        return calendar.type

    def mails_doc_formatter(self, mail, mail_type, timezone):
        document = {
            "_id": mail.id,
            "_timestamp": ews_format_to_datetime(
                source_datetime=mail.last_modified_time, timezone=timezone
            ),
            "title": mail.subject,
            "type": mail_type["constant"],
            "sender": mail.sender.email_address if mail.sender else None,
            "to_recipients": [
                recipient.email_address
                for recipient in (mail.to_recipients or [])
                if recipient and recipient.email_address
            ],
            "cc_recipients": [
                recipient.email_address
                for recipient in (mail.cc_recipients or [])
                if recipient and recipient.email_address
            ],
            "bcc_recipients": [
                recipient.email_address
                for recipient in (mail.bcc_recipients or [])
                if recipient and recipient.email_address
            ],
            "importance": mail.importance,
            "categories": list((mail.categories or [])),
            "message": html_to_text(html=mail.body),
        }
        folder_name = mail_type.get("folder_name")
        if folder_name is not None:
            document["folder_name"] = folder_name
        return document

    def calendar_doc_formatter(self, calendar, child_calendar, timezone):
        document = {
            "_id": calendar.id,
            "_timestamp": ews_format_to_datetime(
                source_datetime=calendar.last_modified_time, timezone=timezone
            ),
            "type": "Calendar",
            "title": calendar.subject,
            "meeting_type": self._calendar_meeting_type(calendar),
            "organizer": calendar.organizer.email_address
            if calendar.organizer
            else None,
        }

        if child_calendar in ["Folder (Birthdays)", "Birthdays (Birthdays)"]:
            # calendar.start may be missing; guard against splitting a None.
            birthday = ews_format_to_datetime(
                source_datetime=calendar.start, timezone=timezone
            )
            document.update(
                {
                    "date": birthday.split("T", 1)[0] if birthday else None,
                }
            )
        else:
            document.update(
                {
                    "attendees": [
                        attendee.mailbox.email_address
                        for attendee in (calendar.required_attendees or [])
                        if attendee
                        and attendee.mailbox
                        and attendee.mailbox.email_address
                    ],
                    "start_date": ews_format_to_datetime(
                        source_datetime=calendar.start, timezone=timezone
                    ),
                    "end_date": ews_format_to_datetime(
                        source_datetime=calendar.end, timezone=timezone
                    ),
                    "location": calendar.location,
                    "content": html_to_text(html=calendar.body),
                }
            )

        return document

    def task_doc_formatter(self, task, timezone):
        return {
            "_id": task.id,
            "_timestamp": ews_format_to_datetime(
                source_datetime=task.last_modified_time, timezone=timezone
            ),
            "type": "Task",
            "title": task.subject,
            "owner": task.owner,
            "start_date": ews_format_to_datetime(
                source_datetime=task.start_date, timezone=timezone
            ),
            "due_date": ews_format_to_datetime(
                source_datetime=task.due_date, timezone=timezone
            ),
            "complete_date": ews_format_to_datetime(
                source_datetime=task.complete_date, timezone=timezone
            ),
            "categories": list((task.categories or [])),
            "importance": task.importance,
            "content": task.text_body,
            "status": task.status,
        }

    def contact_doc_formatter(self, contact, timezone):
        return {
            "_id": contact.id,
            "type": "Contact",
            "_timestamp": ews_format_to_datetime(
                source_datetime=contact.last_modified_time, timezone=timezone
            ),
            "name": contact.display_name,
            "email_addresses": [
                email.email
                for email in (contact.email_addresses or [])
                if email and email.email
            ],
            "contact_numbers": [
                number.phone_number
                for number in (contact.phone_numbers or [])
                if number and number.phone_number
            ],
            "company_name": contact.company_name,
            "birthday": ews_format_to_datetime(
                source_datetime=contact.birthday, timezone=timezone
            ),
        }

    def distribution_list_doc_formatter(self, distribution_list, timezone):
        # A contact group has members, not per-contact fields, so it needs its own shape.
        return {
            "_id": distribution_list.id,
            "type": "Distribution List",
            "_timestamp": ews_format_to_datetime(
                source_datetime=distribution_list.last_modified_time,
                timezone=timezone,
            ),
            "name": distribution_list.display_name,
            "email_addresses": [
                member.mailbox.email_address
                for member in (distribution_list.members or [])
                if member and member.mailbox and member.mailbox.email_address
            ],
        }

    @staticmethod
    def _attachment_refs(attachments):
        refs = []
        for attachment in attachments or []:
            attachment_id = (
                attachment.attachment_id.id if attachment.attachment_id else None
            )
            if not attachment_id:
                continue
            refs.append({"id": attachment_id, "title": attachment.name})
        return refs

    def add_attachments_field(self, document, outlook_object):
        refs = self._attachment_refs(outlook_object.attachments)
        if refs:
            document["attachments"] = refs

    def attachment_doc_formatter(
        self, attachment, attachment_type, timezone, parent_id
    ):
        attachment_id = (
            attachment.attachment_id.id if attachment.attachment_id else None
        )
        return {
            "_id": attachment_id,
            "title": attachment.name,
            "type": attachment_type,
            "parent_id": parent_id,
            "_timestamp": ews_format_to_datetime(
                source_datetime=attachment.last_modified_time, timezone=timezone
            ),
            "size": attachment.size,
        }


class OutlookClient:
    """Outlook client to handle API calls made to Outlook"""

    def __init__(self, configuration):
        self._sleeps = CancellableSleeps()
        self.configuration = configuration
        self._logger = logger
        self.is_cloud = self.configuration["data_source"] == OUTLOOK_CLOUD
        self.sync_all_mail_folders = self.configuration.get(
            "sync_all_mail_folders", False
        )
        self.ssl_enabled = self.configuration.get("ssl_enabled", False)
        self.certificate = self.configuration.get("ssl_ca", None)

        if self.ssl_enabled and self.certificate:
            self.ssl_ca = get_pem_format(self.certificate)
        else:
            self.ssl_ca = ""

    def set_logger(self, logger_):
        self._logger = logger_

    @cached_property
    def _get_user_instance(self):
        if self.is_cloud:
            return Office365Users(
                client_id=self.configuration["client_id"],
                client_secret=self.configuration["client_secret"],
                tenant_id=self.configuration["tenant_id"],
            )

        return ExchangeUsers(
            ad_server=self.configuration["active_directory_server"],
            domain=self.configuration["domain"],
            exchange_server=self.configuration["exchange_server"],
            user=self.configuration["username"],
            password=self.configuration["password"],
            ssl_enabled=self.ssl_enabled,
            ssl_ca=self.ssl_ca,
        )

    async def _fetch_all_users(self):
        self._logger.debug("Fetching all users.")
        async for user in self._get_user_instance.get_users():
            yield user

    async def ping(self):
        await anext(self._get_user_instance.get_users())

    async def _resolve_default_mail_folder(self, account, mail_type):
        if mail_type["folder"] == "archive":
            # "Archive" has no distinguished ID; resolve by name, skip if absent.
            folder_object = await asyncio.to_thread(
                lambda: account.msg_folder_root / "Archive"
            )
            if not isinstance(folder_object, Messages):
                self._logger.debug(
                    f"Skipping 'Archive' folder for {account.primary_smtp_address}: "
                    f"not a mail folder ({type(folder_object).__name__})"
                )
                return None
            return folder_object

        return await asyncio.to_thread(getattr, account, mail_type["folder"])

    async def get_mails(self, account):
        synced_folder_ids = set()
        for mail_type in MAIL_TYPES:
            self._logger.debug(
                f"Fetching {mail_type['folder']} mails for {account.primary_smtp_address}"
            )
            try:
                folder_object = await self._resolve_default_mail_folder(
                    account, mail_type
                )
            except FOLDER_SKIP_ERRORS:
                self._logger.warning(
                    f"Could not resolve {mail_type['folder']} folder for "
                    f"{account.primary_smtp_address}, skipping."
                )
                continue

            if folder_object is None:
                continue

            sync_id = _folder_sync_id(folder_object)
            if sync_id is not None:
                synced_folder_ids.add(sync_id)

            async for mail in _iter_folder_items(folder_object, MAIL_FIELDS):
                yield mail, mail_type

        if not self.sync_all_mail_folders:
            return

        try:
            extra_folders = await asyncio.to_thread(
                _discover_additional_mail_folders,
                account.msg_folder_root,
                synced_folder_ids,
            )
        except EXTRA_MAIL_FOLDER_ERRORS:
            self._logger.warning(
                f"Could not walk mail folders for {account.primary_smtp_address}, "
                "skipping additional folders."
            )
            return

        for folder_object in extra_folders:
            folder_name = getattr(folder_object, "name", None) or "unknown"
            mail_type = {"constant": MAIL_OBJECT, "folder_name": folder_name}
            self._logger.debug(
                f"Fetching additional mail folder {folder_name!r} for "
                f"{account.primary_smtp_address}"
            )
            async with aclosing(
                _iter_folder_items(folder_object, MAIL_FIELDS)
            ) as mails:
                while True:
                    # Guard the fetch, not the yield, which would also swallow
                    # errors raised by the consumer.
                    try:
                        mail = await anext(mails)
                    except StopAsyncIteration:
                        break
                    except EXTRA_MAIL_FOLDER_ERRORS as error:
                        self._logger.warning(
                            f"Could not fetch mail from folder {folder_name!r} for "
                            f"{account.primary_smtp_address}, skipping the rest "
                            f"of the folder: {error.__class__.__name__}."
                        )
                        break
                    yield mail, mail_type  # noqa: ASYNC119

    async def get_calendars(self, account):
        # Resolve the folder off the event loop (blocking call); skip if absent.
        try:
            folder = await asyncio.to_thread(getattr, account, "calendar")
        except FOLDER_SKIP_ERRORS:
            self._logger.warning(
                f"Could not resolve Calendar folder for {account.primary_smtp_address}, skipping."
            )
            return
        async for calendar in _iter_folder_items(folder, CALENDAR_FIELDS):
            yield calendar

    async def get_child_calendars(self, account):
        # Resolve folder and children off the event loop; skip if absent.
        try:
            child_calendars = await asyncio.to_thread(
                lambda: list(account.calendar.children)
            )
        except FOLDER_SKIP_ERRORS:
            self._logger.warning(
                f"Could not resolve Calendar folder for {account.primary_smtp_address}, "
                "skipping child calendars."
            )
            return
        for child_calendar in child_calendars:
            # A non-calendar child can't take CALENDAR_FIELDS; skip it up front.
            if not isinstance(child_calendar, Calendar):
                self._logger.debug(
                    f"Skipping non-calendar child folder "
                    f"{getattr(child_calendar, 'name', 'unknown')} "
                    f"({type(child_calendar).__name__}) for {account.primary_smtp_address}"
                )
                continue
            async for calendar in _iter_folder_items(child_calendar, CALENDAR_FIELDS):
                yield calendar, child_calendar

    async def get_tasks(self, account):
        # Resolve the folder off the event loop (blocking call); skip if absent.
        try:
            folder = await asyncio.to_thread(getattr, account, "tasks")
        except FOLDER_SKIP_ERRORS:
            self._logger.warning(
                f"Could not resolve Tasks folder for {account.primary_smtp_address}, skipping."
            )
            return
        async for task in _iter_folder_items(folder, TASK_FIELDS):
            yield task

    async def get_contacts(self, account):
        # account.contacts uses a locale-agnostic distinguished folder ID; resolve
        # it off the event loop (blocking call); skip if absent.
        try:
            folder = await asyncio.to_thread(getattr, account, "contacts")
        except FOLDER_SKIP_ERRORS:
            self._logger.warning(
                f"Could not resolve Contacts folder for {account.primary_smtp_address}, skipping."
            )
            return
        async for contact in _iter_folder_items(folder, CONTACT_FOLDER_FIELDS):
            yield contact


class OutlookDataSource(BaseDataSource):
    """Outlook"""

    name = "Outlook"
    service_type = "outlook"
    incremental_sync_enabled = True
    dls_enabled = True

    def __init__(self, configuration):
        """Setup the connection to the Outlook

        Args:
            configuration (DataSourceConfiguration): Object of DataSourceConfiguration class.
            logger_ (DocumentLogger): Object of DocumentLogger class.
        """
        super().__init__(configuration=configuration)
        self.configuration = configuration
        self.doc_formatter = OutlookDocFormatter()

    @cached_property
    def client(self):
        return OutlookClient(configuration=self.configuration)

    def _set_internal_logger(self):
        self.client.set_logger(self._logger)

    @classmethod
    def get_default_configuration(cls):
        """Get the default configuration for Outlook

        Returns:
            dictionary: Default configuration.
        """
        return {
            "data_source": {
                "display": "dropdown",
                "label": "Outlook data source",
                "options": [
                    {"label": "Outlook Cloud", "value": OUTLOOK_CLOUD},
                    {"label": "Outlook Server", "value": OUTLOOK_SERVER},
                ],
                "order": 1,
                "type": "str",
                "value": OUTLOOK_CLOUD,
            },
            "tenant_id": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_CLOUD}],
                "label": "Tenant ID",
                "order": 2,
                "type": "str",
            },
            "client_id": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_CLOUD}],
                "label": "Client ID",
                "order": 3,
                "type": "str",
            },
            "client_secret": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_CLOUD}],
                "label": "Client Secret Value",
                "order": 4,
                "sensitive": True,
                "type": "str",
            },
            "exchange_server": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_SERVER}],
                "label": "Exchange Server",
                "order": 5,
                "tooltip": "Exchange server's IP address. E.g. 127.0.0.1",
                "type": "str",
            },
            "active_directory_server": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_SERVER}],
                "label": "Active Directory Server",
                "order": 6,
                "tooltip": "Active Directory server's IP address. E.g. 127.0.0.1",
                "type": "str",
            },
            "username": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_SERVER}],
                "label": "Exchange server username",
                "order": 7,
                "type": "str",
            },
            "password": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_SERVER}],
                "label": "Exchange server password",
                "order": 8,
                "sensitive": True,
                "type": "str",
            },
            "domain": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_SERVER}],
                "label": "Exchange server domain name",
                "order": 9,
                "tooltip": "Domain name such as gmail.com, outlook.com",
                "type": "str",
            },
            "ssl_enabled": {
                "depends_on": [{"field": "data_source", "value": OUTLOOK_SERVER}],
                "display": "toggle",
                "label": "Enable SSL",
                "order": 10,
                "type": "bool",
                "value": False,
            },
            "ssl_ca": {
                "depends_on": [
                    {"field": "data_source", "value": OUTLOOK_SERVER},
                    {"field": "ssl_enabled", "value": True},
                ],
                "label": "SSL certificate",
                "order": 11,
                "type": "str",
            },
            "sync_all_mail_folders": {
                "display": "toggle",
                "label": "Sync all mail folders",
                "order": 12,
                "tooltip": "When enabled, indexes the user mail folders in each mailbox, not only Inbox, Sent, Junk, and Archive. System folders such as Deleted Items, Drafts, Outbox, and search folders are never indexed. Expect longer syncs, more Exchange load, and a larger index.",
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": False,
            },
            "use_text_extraction_service": {
                "display": "toggle",
                "label": "Use text extraction service",
                "order": 13,
                "tooltip": "Requires a separate deployment of the Elastic Text Extraction Service. Requires that pipeline settings disable text extraction.",
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": False,
            },
            "use_document_level_security": {
                "display": "toggle",
                "label": "Enable document level security",
                "order": 14,
                "tooltip": "Document level security ensures identities and permissions set in Outlook are maintained in Elasticsearch. This enables you to restrict and personalize read-access users and groups have to documents in this index. Access control syncs ensure this metadata is kept up to date in your Elasticsearch documents.",
                "type": "bool",
                "value": False,
            },
        }

    async def validate_config(self):
        """Validate the configuration and the SSL certificate content.

        The base field checks only confirm the certificate is present; this also
        confirms it actually loads, so a bad certificate fails here instead of
        mid-sync with an opaque SSL error.

        Raises:
            ConfigurableFieldValueError: if SSL is enabled for an Exchange server
                source but the certificate is not a loadable PEM certificate.
        """
        await super().validate_config()
        self._validate_ssl_certificate()

    def _validate_ssl_certificate(self):
        if (
            self.configuration["data_source"] != OUTLOOK_SERVER
            or not self.configuration["ssl_enabled"]
        ):
            return

        # The base already rejects a missing field; here we confirm the cert
        # actually loads (as the sync path does) so it fails now, not mid-sync.
        # An empty cadata is treated as invalid, since it would silently fall
        # back to the system CAs.
        try:
            if not self.client.ssl_ca:
                empty_cert_msg = "certificate is empty after normalization"
                raise ValueError(empty_cert_msg)
            ssl.create_default_context(cadata=self.client.ssl_ca)
        except (ssl.SSLError, ValueError) as exception:
            msg = (
                "The provided SSL certificate is not valid. Provide a valid "
                "PEM-encoded certificate."
            )
            raise ConfigurableFieldValueError(msg) from exception

    def _dls_enabled(self):
        """Check if document level security is enabled. This method checks whether document level security (DLS) is enabled based on the provided configuration.

        Returns:
            bool: True if document level security is enabled, False otherwise.
        """
        if (
            self._features is None
            or not self._features.document_level_security_enabled()
        ):
            return False

        return self.configuration["use_document_level_security"]

    async def get_access_control(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        if not self._dls_enabled():
            self._logger.warning("DLS is not enabled. Skipping")
            return

        async for users in self.client._fetch_all_users():
            if self.configuration["data_source"] == OUTLOOK_CLOUD:
                for user in users.get("value", []):
                    yield await self._user_access_control_doc(user=user)
            elif _extract_ldap_mail(users.get("attributes", {})):
                yield await self._user_access_control_doc_for_server(users=users)

    async def _user_access_control_doc(self, user):
        user_id = user.get("id", "")
        display_name = user.get("displayName", "")
        user_email = user.get("mail", "")
        job_title = user.get("jobTitle", "")

        _prefixed_user_id = _prefix_user_id(user_id=user_id)
        _prefixed_display_name = _prefix_display_name(user=display_name)
        _prefixed_email = _prefix_email(email=user_email)
        _prefixed_job = _prefix_job(job_title=job_title)
        return {
            "_id": user_id,
            "identity": {
                "user_id": _prefixed_user_id,
                "display_name": _prefixed_display_name,
                "email": _prefixed_email,
                "job_title": _prefixed_job,
            },
            "created_at": iso_utc(),
        } | es_access_control_query(
            access_control=[_prefixed_user_id, _prefixed_display_name, _prefixed_email]
        )

    async def _user_access_control_doc_for_server(self, users):
        dn = users.get("dn", "")
        if "=" in dn:
            name_metadata = dn.split("=", 1)[1]
            display_name = name_metadata.split(",", 1)[0]
        else:
            display_name = dn or ""
        user_email = _extract_ldap_mail(users.get("attributes", {}))
        user_id = hash_id(user_email)

        _prefixed_user_id = _prefix_user_id(user_id=user_id)
        _prefixed_display_name = _prefix_display_name(user=display_name)
        _prefixed_email = _prefix_email(email=user_email)
        return {
            "_id": user_id,
            "identity": {
                "user_id": _prefixed_user_id,
                "display_name": _prefixed_display_name,
                "email": _prefixed_email,
            },
            "created_at": iso_utc(),
        } | es_access_control_query(
            access_control=[_prefixed_user_id, _prefixed_display_name, _prefixed_email]
        )

    def _decorate_with_access_control(self, document, access_control):
        if self._dls_enabled():
            identities = document.get(ACCESS_CONTROL, []) + access_control
            document[ACCESS_CONTROL] = list(
                {identity for identity in identities if identity is not None}
            )
        return document

    async def close(self):
        await self.client._get_user_instance.close()

    async def get_content(self, attachment, timezone, timestamp=None, doit=False):
        """Extracts the content for allowed file types.

        Args:
            attachment (dictionary): Formatted attachment document.
            timezone (str): User timezone for _timestamp
            timestamp (timestamp, optional): Timestamp of attachment last modified. Defaults to None.
            doit (boolean, optional): Boolean value for whether to get content or not. Defaults to False.

        Returns:
            dictionary: Content document with _id, _timestamp and attachment content
        """
        if not attachment.attachment_id:
            return

        # Only FileAttachment exposes raw `content`; ItemAttachment does not.
        if not isinstance(attachment, FileAttachment):
            self._logger.debug(
                f"Skipping non-file attachment {attachment.attachment_id.id} "
                f"({type(attachment).__name__})"
            )
            return

        # `size` is optional in EWS and may be None.
        file_size = attachment.size
        if not (doit and file_size and file_size > 0):  # pyright: ignore[reportOperatorIssue]
            return

        filename = attachment.name
        if not filename:
            self._logger.debug(
                f"Skipping attachment {attachment.attachment_id.id} without a filename"  # pyright: ignore[reportAttributeAccessIssue]
            )
            return
        file_extension = self.get_file_extension(filename)
        if not self.can_file_be_downloaded(
            file_extension,
            filename,
            file_size,
        ):
            return

        document = {
            "_id": attachment.attachment_id.id,  # pyright: ignore[reportAttributeAccessIssue]
            "_timestamp": ews_format_to_datetime(
                source_datetime=attachment.last_modified_time, timezone=timezone
            ),
        }
        return await self.download_and_extract_file(
            document,
            filename,
            file_extension,
            partial(self.download_func, attachment.content),
        )

    async def download_func(self, content):
        """This is a fake-download function
        Its only purpose is to allow attachment content to be
        written to a temp file.
        This is because outlook doesn't download files,
        it instead contains a key with bytes in its response.
        """
        yield content

    async def _fetch_attachments(
        self, attachment_type, outlook_object, timezone, account
    ):
        for attachment in outlook_object.attachments or []:
            if not attachment.attachment_id:
                self._logger.warning(
                    f"Skipping attachment without an ID on item {outlook_object.id}"
                )
                continue
            document = self.doc_formatter.attachment_doc_formatter(
                attachment=attachment,
                attachment_type=attachment_type,
                timezone=timezone,
                parent_id=outlook_object.id,
            )
            yield (
                self._decorate_with_access_control(
                    document, _mailbox_access_control(account)
                ),
                partial(
                    self.get_content, attachment=copy(attachment), timezone=timezone
                ),
            )

    async def _fetch_mails(self, account, timezone):
        async for mail, mail_type in self.client.get_mails(account=account):
            # Skip strays lacking mail fields (e.g. `sender`).
            if not isinstance(mail, MAIL_ITEM_TYPES):
                mail_location = mail_type.get("folder_name") or mail_type["constant"]
                self._logger.warning(
                    f"Skipping non-mail item {type(mail).__name__} "
                    f"({getattr(mail, 'id', 'unknown')}) in "
                    f"{mail_location} for {account.primary_smtp_address}"
                )
                continue
            document = self.doc_formatter.mails_doc_formatter(
                mail=mail,
                mail_type=mail_type,
                timezone=timezone,
            )
            self.doc_formatter.add_attachments_field(document, mail)
            yield (
                self._decorate_with_access_control(
                    document, _mailbox_access_control(account)
                ),
                None,
            )

            if mail.has_attachments:
                async for doc in self._fetch_attachments(
                    attachment_type=MAIL_ATTACHMENT,
                    outlook_object=mail,
                    timezone=timezone,
                    account=account,
                ):
                    yield doc

    async def _fetch_contacts(self, account, timezone):
        self._logger.debug(f"Fetching contacts for {account.primary_smtp_address}")
        async for contact in self.client.get_contacts(account=account):
            # Route Contact vs DistributionList; skip anything else.
            if isinstance(contact, Contact):
                document = self.doc_formatter.contact_doc_formatter(
                    contact=contact,
                    timezone=timezone,
                )
            elif isinstance(contact, DistributionList):
                document = self.doc_formatter.distribution_list_doc_formatter(
                    distribution_list=contact,
                    timezone=timezone,
                )
            else:
                self._logger.warning(
                    f"Skipping unexpected Contacts item type "
                    f"{type(contact).__name__} "
                    f"({getattr(contact, 'id', 'unknown')}) for "
                    f"{account.primary_smtp_address}; expected Contact or "
                    "DistributionList"
                )
                continue
            yield (
                self._decorate_with_access_control(
                    document, _mailbox_access_control(account)
                ),
                None,
            )

    async def _fetch_tasks(self, account, timezone):
        self._logger.debug(f"Fetching tasks for {account.primary_smtp_address}")
        async for task in self.client.get_tasks(account=account):
            # Skip strays lacking task fields (e.g. `status`).
            if not isinstance(task, TASK_ITEM_TYPES):
                self._logger.warning(
                    f"Skipping non-task item {type(task).__name__} "
                    f"({getattr(task, 'id', 'unknown')}) in tasks folder "
                    f"for {account.primary_smtp_address}"
                )
                continue
            document = self.doc_formatter.task_doc_formatter(
                task=task, timezone=timezone
            )
            self.doc_formatter.add_attachments_field(document, task)
            yield (
                self._decorate_with_access_control(
                    document, _mailbox_access_control(account)
                ),
                None,
            )

            if task.has_attachments:
                async for doc in self._fetch_attachments(
                    attachment_type=TASK_ATTACHMENT,
                    outlook_object=task,
                    timezone=timezone,
                    account=account,
                ):
                    yield doc

    async def _fetch_calendars(self, account, timezone):
        self._logger.debug(f"Fetching calendars for {account.primary_smtp_address}")
        async for calendar in self.client.get_calendars(account=account):
            async for doc in self._enqueue_calendars(
                calendar=calendar,
                child_calendar=calendar,
                timezone=timezone,
                account=account,
            ):
                yield doc

    async def _fetch_child_calendars(self, account, timezone):
        self._logger.debug(
            f"Fetching child calendars for {account.primary_smtp_address}"
        )
        async for calendar, child_calendar in self.client.get_child_calendars(
            account=account
        ):
            async for doc in self._enqueue_calendars(
                calendar=calendar,
                child_calendar=child_calendar,
                timezone=timezone,
                account=account,
            ):
                yield doc

    async def _enqueue_calendars(self, calendar, child_calendar, timezone, account):
        # Skip strays lacking calendar fields (e.g. `type`).
        if not isinstance(calendar, CALENDAR_ITEM_TYPES):
            self._logger.warning(
                f"Skipping non-calendar item {type(calendar).__name__} "
                f"({getattr(calendar, 'id', 'unknown')}) in calendar folder "
                f"for {account.primary_smtp_address}"
            )
            return

        document = self.doc_formatter.calendar_doc_formatter(
            calendar=calendar,
            child_calendar=str(child_calendar),
            timezone=timezone,
        )
        self.doc_formatter.add_attachments_field(document, calendar)
        yield (
            self._decorate_with_access_control(
                document, _mailbox_access_control(account)
            ),
            None,
        )

        if calendar.has_attachments:
            async for doc in self._fetch_attachments(
                attachment_type=CALENDAR_ATTACHMENT,
                outlook_object=calendar,
                timezone=timezone,
                account=account,
            ):
                yield doc

    async def ping(self):
        """Verify the connection with Outlook"""
        await self.client.ping()
        self._logger.info("Successfully connected to Outlook")

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Executes the logic to fetch outlook objects in async manner

        Args:
            filtering (Filtering): Object of class Filtering

        Yields:
            dictionary: dictionary containing meta-data of the files.
        """
        async for account in self.client._get_user_instance.get_user_accounts():
            timezone = account.default_timezone or UTC
            try:
                async for mail in self._fetch_mails(account=account, timezone=timezone):
                    yield mail

                async for contact in self._fetch_contacts(
                    account=account, timezone=timezone
                ):
                    yield contact

                async for task in self._fetch_tasks(account=account, timezone=timezone):
                    yield task

                async for calendar in self._fetch_calendars(
                    account=account, timezone=timezone
                ):
                    yield calendar

                async for child_calendar in self._fetch_child_calendars(
                    account=account, timezone=timezone
                ):
                    yield child_calendar
            except (
                ErrorNonExistentMailbox,
                ErrorNonPrimarySmtpAddress,
                ErrorAccessDenied,
            ) as error:
                # Account-specific failure: skip this account. Connection-wide errors
                # propagate so an empty "successful" sync can't wipe the index.
                self._logger.warning(
                    f"Skipping account {account.primary_smtp_address}: "
                    f"{error.__class__.__name__}."
                )
