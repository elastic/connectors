#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

from functools import cached_property, partial

from aiohttp.client_exceptions import ClientResponseError
from connectors_sdk.source import BaseDataSource
from connectors_sdk.utils import iso_utc

from connectors.access_control import ACCESS_CONTROL, es_access_control_query
from connectors.sources.outlook_cloud.client import (
    NoAccessibleMailboxes,
    OutlookCloudClient,
)
from connectors.sources.outlook_cloud.constants import (
    BIRTHDAYS_CALENDAR_NAME,
    CALENDAR_ATTACHMENT,
    DEFAULT_MAIL_FOLDERS,
    GRAPH_BASE_URL,
    MAIL_ATTACHMENT,
    TASK_ATTACHMENT,
)
from connectors.sources.outlook_cloud.formatter import OutlookCloudDocFormatter
from connectors.sources.outlook_cloud.mail_eml import mail_attachment_base64
from connectors.sources.outlook_cloud.utils import (
    mailbox_access_control,
    prefix_display_name,
    prefix_email,
    prefix_job,
    prefix_user_id,
)
from connectors.utils import url_encode


class OutlookCloudDataSource(BaseDataSource):
    """Outlook Cloud (Exchange Online) through Microsoft Graph.

    Not registered in `connectors/config.py` on purpose (dark launch): the service type is
    added there by the last content-sync PR of #4264, so no release exposes a connector
    that cannot sync yet.

    Incremental syncs skip documents whose `_timestamp` has not changed (the framework
    default; `get_docs_incrementally` is not overridden), like legacy `outlook`. They
    do not detect deletions: a full sync does.
    """

    name = "Outlook Cloud"
    service_type = "outlook_cloud"
    dls_enabled = True
    incremental_sync_enabled = True

    def __init__(self, configuration):
        super().__init__(configuration=configuration)
        self.configuration = configuration
        self.doc_formatter = OutlookCloudDocFormatter()

    @cached_property
    def client(self):
        return OutlookCloudClient(configuration=self.configuration)

    def _set_internal_logger(self):
        self.client.set_logger(self._logger)

    @classmethod
    def get_default_configuration(cls):
        return {
            "tenant_id": {
                "label": "Tenant ID",
                "order": 1,
                "type": "str",
            },
            "client_id": {
                "label": "Client ID",
                "order": 2,
                "type": "str",
            },
            "client_secret": {
                "label": "Client secret value",
                "order": 3,
                "sensitive": True,
                "type": "str",
            },
            "sync_all_mail_folders": {
                "display": "toggle",
                "label": "Sync all mail folders",
                "order": 4,
                "tooltip": "When enabled, indexes the user mail folders in each mailbox, not only Inbox, Sent, Junk, and Archive. System folders such as Deleted Items, Drafts, Outbox, and search folders are never indexed. Expect longer syncs, more Microsoft Graph load, and a larger index.",
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": False,
            },
            "use_text_extraction_service": {
                "display": "toggle",
                "label": "Use text extraction service",
                "order": 5,
                "tooltip": "Requires a separate deployment of the Elastic Text Extraction Service. Requires that pipeline settings disable text extraction.",
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": False,
            },
            "include_full_raw_message": {
                "display": "toggle",
                "label": "Index full raw email (including headers)",
                "order": 6,
                "tooltip": (
                    "When disabled (default), the email body and a small set of headers "
                    "(such as Subject, From, and To) are indexed. "
                    "Enable to keep the full raw message including routing and "
                    "authentication headers - useful for edge cases where body "
                    "extraction misses content."
                ),
                "type": "bool",
                "value": False,
            },
            "use_document_level_security": {
                "display": "toggle",
                "label": "Enable document level security",
                "order": 7,
                "tooltip": "Document level security ensures identities and permissions set in Outlook are maintained in Elasticsearch. This enables you to restrict and personalize read-access users and groups have to documents in this index. Access control syncs ensure this metadata is kept up to date in your Elasticsearch documents.",
                "type": "bool",
                "value": False,
            },
        }

    def _dls_enabled(self):
        if (
            self._features is None
            or not self._features.document_level_security_enabled()
        ):
            return False
        return self.configuration["use_document_level_security"]

    def _decorate_with_access_control(self, document, access_control):
        if self._dls_enabled():
            identities = document.get(ACCESS_CONTROL, []) + access_control
            document[ACCESS_CONTROL] = list(
                {identity for identity in identities if identity is not None}
            )
        return document

    async def get_access_control(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        if not self._dls_enabled():
            self._logger.warning("DLS is not enabled. Skipping")
            return

        async for user in self.client.get_users():
            yield self._user_access_control_doc(user)

    @staticmethod
    def _user_access_control_doc(user):
        user_id = user.get("id", "")
        prefixed_user_id = prefix_user_id(user_id)
        prefixed_display_name = prefix_display_name(user.get("displayName", ""))
        prefixed_email = prefix_email(user.get("mail", ""))
        return {
            "_id": user_id,
            "identity": {
                "user_id": prefixed_user_id,
                "display_name": prefixed_display_name,
                "email": prefixed_email,
                "job_title": prefix_job(user.get("jobTitle", "")),
            },
            "created_at": iso_utc(),
        } | es_access_control_query(
            access_control=[prefixed_user_id, prefixed_display_name, prefixed_email]
        )

    async def close(self):
        client = self.__dict__.get("client")
        if client is not None:
            await client.close()

    async def ping(self):
        try:
            await self.client.ping()
            self._logger.info("Successfully connected to Microsoft Graph")
        except Exception:
            self._logger.exception("Error while connecting to Microsoft Graph")
            raise

    async def _mail_attachment(self, user_id, message):
        include_full_raw = self.configuration["include_full_raw_message"]
        raw_bytes = None
        if include_full_raw:
            try:
                raw_bytes = await self.client.get_raw_message(user_id, message["id"])
            except ClientResponseError as error:
                if error.status != 404:
                    raise
        return mail_attachment_base64(
            message=message,
            include_full_raw_message=include_full_raw,
            raw_mime_bytes=raw_bytes,
            logger=self._logger,
        )

    async def get_content(
        self, content_url, filename, size, identity, timestamp=None, doit=False
    ):
        """Download one attachment when the framework asks for it (`doit`).

        Size and extension limits are checked first. Returns None to skip. `identity` is the
        `_id` and `_timestamp` of the attachment; `timestamp` is passed by the sink and unused.
        """
        if not (doit and size and size > 0 and filename):
            return
        extension = self.get_file_extension(filename)
        if not self.can_file_be_downloaded(extension, filename, size):
            return
        try:
            content = await self.client.get_attachment_content(content_url)
        except Exception as error:
            # The framework drops a document whose lazy download raises. Without content it
            # is still indexed with its metadata.
            self._logger.warning(
                f"Could not download attachment {filename!r}, indexing it without content: {error}"
            )
            return
        if content is None:
            return
        return await self.download_and_extract_file(
            dict(identity),
            filename,
            extension,
            partial(self._downloaded, content),
        )

    @staticmethod
    async def _downloaded(content):
        """The bytes are already in memory; this lets them reach the temp file."""
        yield content

    def _attachment_documents(
        self, attachments, attachment_type, parent_id, content_prefix, access_control
    ):
        """Yield (document, lazy_download) for each file attachment of a parent."""
        for attachment in attachments:
            document = self.doc_formatter.attachment_doc_formatter(
                attachment, attachment_type, parent_id
            )
            yield (
                self._decorate_with_access_control(document, access_control),
                partial(
                    self.get_content,
                    content_url=f"{content_prefix}/attachments/{url_encode(attachment['id'])}/$value",
                    filename=attachment.get("name"),
                    size=attachment.get("size"),
                    identity={
                        "_id": document["_id"],
                        "_timestamp": document["_timestamp"],
                    },
                ),
            )

    async def _yield_mail_documents(
        self, user_id, folder_segment, mail_type, access_control
    ):
        async for message in self.client.get_messages(
            user_id, folder_segment, mail_type
        ):
            document = self.doc_formatter.mail_doc_formatter(message, mail_type)
            document["_attachment"] = await self._mail_attachment(user_id, message)
            attachments = self.doc_formatter.file_attachments(
                message.get("attachments")
            )
            self.doc_formatter.add_attachments_field(document, attachments)
            yield self._decorate_with_access_control(document, access_control), None
            for item in self._attachment_documents(
                attachments,
                MAIL_ATTACHMENT,
                message["id"],
                f"{GRAPH_BASE_URL}/users/{user_id}/messages/{url_encode(message['id'])}",
                access_control,
            ):
                yield item

    async def _yield_user_mail(self, user):
        user_id = user["id"]
        access_control = mailbox_access_control(user)
        for entry in DEFAULT_MAIL_FOLDERS:
            mail_type = {"constant": entry["constant"]}
            async for document, lazy_download in self._yield_mail_documents(
                user_id, entry["well_known"], mail_type, access_control
            ):
                yield document, lazy_download

        if not self.configuration["sync_all_mail_folders"]:
            return

        async for folder in self.client.get_additional_mail_folders(user_id):
            async for document, lazy_download in self._yield_mail_documents(
                user_id, folder["folder_id"], folder["mail_type"], access_control
            ):
                yield document, lazy_download

    async def _yield_calendar_documents(self, user_id, access_control, calendar=None):
        birthday = bool(calendar) and calendar.get("name") == BIRTHDAYS_CALENDAR_NAME
        async for event in self.client.get_events(user_id, calendar):
            document = self.doc_formatter.calendar_doc_formatter(event, birthday)
            attachments = self.doc_formatter.file_attachments(event.get("attachments"))
            self.doc_formatter.add_attachments_field(document, attachments)
            yield self._decorate_with_access_control(document, access_control), None
            for item in self._attachment_documents(
                attachments,
                CALENDAR_ATTACHMENT,
                event["id"],
                f"{GRAPH_BASE_URL}/users/{user_id}/events/{url_encode(event['id'])}",
                access_control,
            ):
                yield item

    async def _yield_user_calendars(self, user):
        access_control = mailbox_access_control(user)
        async for document, lazy_download in self._yield_calendar_documents(
            user["id"], access_control
        ):
            yield document, lazy_download

        async for calendar in self.client.get_child_calendars(user):
            async for document, lazy_download in self._yield_calendar_documents(
                user["id"], access_control, calendar
            ):
                yield document, lazy_download

    async def _yield_user_contacts(self, user):
        access_control = mailbox_access_control(user)
        async for contact in self.client.get_contacts(user["id"]):
            yield (
                self._decorate_with_access_control(
                    self.doc_formatter.contact_doc_formatter(contact), access_control
                ),
                None,
            )
        async for distribution_list in self.client.get_distribution_lists(user["id"]):
            yield (
                self._decorate_with_access_control(
                    self.doc_formatter.distribution_list_doc_formatter(
                        distribution_list
                    ),
                    access_control,
                ),
                None,
            )

    async def _yield_user_tasks(self, user):
        user_id = user["id"]
        access_control = mailbox_access_control(user)
        async for task in self.client.get_tasks(user_id):
            document = self.doc_formatter.task_doc_formatter(
                task, user.get("displayName")
            )
            attachments = []
            if task.get("hasAttachments"):
                attachments = self.doc_formatter.file_attachments(
                    [
                        attachment
                        async for attachment in self.client.get_task_attachments(
                            user_id, task["_list_id"], task["id"]
                        )
                    ]
                )
            self.doc_formatter.add_attachments_field(document, attachments)
            yield self._decorate_with_access_control(document, access_control), None
            for item in self._attachment_documents(
                attachments,
                TASK_ATTACHMENT,
                task["id"],
                f"{GRAPH_BASE_URL}/users/{user_id}/todo/lists/{url_encode(task['_list_id'])}/tasks/{url_encode(task['id'])}",
                access_control,
            ):
                yield item

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        self.client.mail_folder_stats.clear()
        self.client.calendar_stats.clear()
        self.client.contact_stats.clear()
        self.client.distribution_list_stats.clear()
        self.client.task_stats.clear()
        async for user in self.client.get_accessible_mailboxes():
            async for document, lazy_download in self._yield_user_mail(user):
                yield document, lazy_download
            async for document, lazy_download in self._yield_user_calendars(user):
                yield document, lazy_download
            async for document, lazy_download in self._yield_user_contacts(user):
                yield document, lazy_download
            async for document, lazy_download in self._yield_user_tasks(user):
                yield document, lazy_download

        stats = self.client.mail_folder_stats
        self._logger.info(
            f"Mail folders: {stats['read']} read, {stats['skipped']} skipped."
        )
        if skipped := self.client.calendar_stats["skipped"]:
            self._logger.info(f"Calendars: {skipped} skipped.")
        if skipped := self.client.contact_stats["skipped"]:
            self._logger.info(f"Contact listings: {skipped} skipped.")
        if skipped := self.client.distribution_list_stats["skipped"]:
            self._logger.info(f"Distribution list listings: {skipped} skipped.")
        if skipped := self.client.task_stats["skipped"]:
            self._logger.info(
                f"To Do returned 403/404 for {skipped} users, so their tasks were skipped. "
                "Check the Tasks.Read.All permission and the user licensing/mailbox."
            )
        if gone := self.client.task_stats["attachments_gone"]:
            self._logger.info(
                f"{gone} tasks were deleted before their attachments were listed."
            )
        if not stats["read"]:
            # Every mailbox passed the access probe, yet no folder could be read (for
            # example the permission was removed during the sync). Failing here keeps
            # an empty result from wiping the index.
            msg = "No mail folder could be read from the accessible mailboxes. Check that Mail.Read is still granted and the Exchange scope has not changed."
            raise NoAccessibleMailboxes(msg)
