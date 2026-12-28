#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from connectors_sdk.logger import logger

from connectors.sources.outlook_cloud.constants import (
    CALENDAR_OBJECT,
    CONTACT_OBJECT,
    DISTRIBUTION_LIST_OBJECT,
    FILE_ATTACHMENT_TYPES,
    TASK_OBJECT,
)
from connectors.sources.outlook_cloud.mail_eml import _smtp_address
from connectors.sources.outlook_cloud.utils import (
    graph_datetime_to_iso_utc,
    graph_event_type_to_legacy,
    graph_importance_to_legacy,
    graph_recurrence_to_legacy,
    graph_task_status_to_legacy,
)
from connectors.utils import html_to_text


class OutlookCloudDocFormatter:
    """Format Microsoft Graph message JSON to Elasticsearch documents."""

    @staticmethod
    def _document_sender(message):
        sender = _smtp_address(message.get("sender"))
        if sender:
            return sender
        return _smtp_address(message.get("from"))

    def mail_doc_formatter(self, message, mail_type):
        document = {
            "_id": message["id"],
            "_timestamp": graph_datetime_to_iso_utc(
                message.get("lastModifiedDateTime")
            ),
            "title": message.get("subject"),
            "type": mail_type["constant"],
            "sender": self._document_sender(message),
            "to_recipients": _recipient_list(message.get("toRecipients")),
            "cc_recipients": _recipient_list(message.get("ccRecipients")),
            "bcc_recipients": _recipient_list(message.get("bccRecipients")),
            "importance": graph_importance_to_legacy(message.get("importance")),
            "categories": list(message.get("categories") or []),
            "message": _message_text(message.get("body")),
        }
        folder_name = mail_type.get("folder_name")
        if folder_name is not None:
            document["folder_name"] = folder_name
        return document

    def calendar_doc_formatter(self, event, birthday=False):
        """Format a Graph event. Birthdays carry only `date`."""
        document = {
            "_id": event["id"],
            "_timestamp": graph_datetime_to_iso_utc(event.get("lastModifiedDateTime")),
            "type": CALENDAR_OBJECT,
            "title": event.get("subject"),
            "meeting_type": _meeting_type(event),
            "organizer": _smtp_address(event.get("organizer")),
        }
        start = _event_time(event.get("start"))
        if birthday:
            document["date"] = start.split("T", 1)[0] if start else None
        else:
            document.update(
                {
                    "attendees": _required_attendees(event.get("attendees")),
                    "start_date": start,
                    "end_date": _event_time(event.get("end")),
                    # Graph sends "" for no location; legacy (EWS) indexes null.
                    "location": (event.get("location") or {}).get("displayName")
                    or None,
                    "content": _message_text(event.get("body")),
                }
            )
        return document

    @staticmethod
    def file_attachments(attachments):
        """File attachments with an id. Item and reference attachments are not indexed."""
        if not isinstance(attachments, list):
            return []
        return [
            attachment
            for attachment in attachments
            if isinstance(attachment, dict)
            and attachment.get("id")
            and attachment.get("@odata.type") in FILE_ATTACHMENT_TYPES
        ]

    @staticmethod
    def add_attachments_field(document, attachments):
        if attachments:
            document["attachments"] = [
                {"id": attachment["id"], "title": attachment.get("name")}
                for attachment in attachments
            ]

    @staticmethod
    def attachment_doc_formatter(attachment, attachment_type, parent_id):
        return {
            "_id": attachment["id"],
            "title": attachment.get("name"),
            "type": attachment_type,
            "parent_id": parent_id,
            "_timestamp": graph_datetime_to_iso_utc(
                attachment.get("lastModifiedDateTime")
            ),
            "size": attachment.get("size"),
        }

    @staticmethod
    def task_doc_formatter(task, owner):
        return {
            "_id": task["id"],
            "_timestamp": graph_datetime_to_iso_utc(task.get("lastModifiedDateTime")),
            "type": TASK_OBJECT,
            "title": task.get("title"),
            "owner": owner,
            "start_date": _task_time(task.get("startDateTime")),
            "due_date": _task_time(task.get("dueDateTime")),
            "complete_date": _task_time(task.get("completedDateTime")),
            "categories": list(task.get("categories") or []),
            "importance": graph_importance_to_legacy(task.get("importance")),
            "content": _message_text(task.get("body")),
            "status": graph_task_status_to_legacy(task.get("status")),
        }

    @staticmethod
    def contact_doc_formatter(contact):
        phones = [
            *(contact.get("businessPhones") or []),
            *(contact.get("homePhones") or []),
            contact.get("mobilePhone"),
        ]
        return {
            "_id": contact["id"],
            "_timestamp": graph_datetime_to_iso_utc(
                contact.get("lastModifiedDateTime")
            ),
            "type": CONTACT_OBJECT,
            "name": contact.get("displayName"),
            "email_addresses": _addresses(contact.get("emailAddresses")),
            "contact_numbers": [phone for phone in phones if phone],
            "company_name": contact.get("companyName"),
            "birthday": _birthday(contact.get("birthday")),
        }

    @staticmethod
    def distribution_list_doc_formatter(distribution_list):
        members = distribution_list.get("members")
        # Rejected, not indexed as []: that would overwrite real members.
        if not isinstance(members, list):
            msg = "malformed distribution list"
            raise ValueError(msg)
        return {
            "_id": distribution_list["id"],
            "_timestamp": graph_datetime_to_iso_utc(
                distribution_list.get("lastModifiedDateTime")
            ),
            "type": DISTRIBUTION_LIST_OBJECT,
            "name": distribution_list.get("displayName"),
            # Members are {"id": <email>, "displayName", "type": "oneOff", "memberId": ""}.
            "email_addresses": _addresses(members),
        }


def _birthday(value):
    """None when Graph has no birthday (empty, or the `0001-01-01` placeholder) or it cannot be read."""
    if not value or str(value).startswith("0001-01-01"):
        return None
    try:
        return graph_datetime_to_iso_utc(value)
    except (ValueError, OverflowError):
        return None


def _addresses(entries):
    if not isinstance(entries, list):
        return []
    found = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        address = _smtp_address({"emailAddress": entry}) if "address" in entry else None
        address = address or _smtp_address(entry)
        member_id = entry.get("id")
        if not address and isinstance(member_id, str) and "@" in member_id:
            address = member_id
        if address:
            found.append(address)
    return found


def _meeting_type(event):
    """`Single`, `Recurring <pattern>`, or the legacy type without a pattern."""
    event_type = graph_event_type_to_legacy(event.get("type"))
    if event_type == "Single":
        return event_type
    pattern = graph_recurrence_to_legacy((event.get("recurrence") or {}).get("pattern"))
    return f"Recurring {pattern}" if pattern else event_type


def _event_time(date_time_zone):
    """A Graph `dateTimeTimeZone` (UTC via the Prefer header) as ISO UTC."""
    return graph_datetime_to_iso_utc((date_time_zone or {}).get("dateTime"))


def _task_time(date_time_zone):
    """A To Do `dateTimeTimeZone` as ISO UTC.

    Unlike events, To Do returns the zone the task was stored in, not UTC.
    shortcut: Windows zone names (no IANA match) give None rather than a wrong time; map them when #4359 shows they occur.
    """
    if not isinstance(date_time_zone, dict):
        return None
    zone = date_time_zone.get("timeZone")
    utc_value = _event_time(date_time_zone)
    if utc_value is None or zone in (None, "UTC"):
        return utc_value
    try:
        local = datetime.strptime(utc_value, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=ZoneInfo(zone)
        )
    except (ValueError, KeyError, OSError, TypeError):
        logger.debug(f"Dropping a task date: unknown time zone {zone!r}.")
        return None
    return local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _required_attendees(attendees):
    if not isinstance(attendees, list):
        return []
    return [
        address
        for address in (
            _smtp_address(attendee)
            for attendee in attendees
            if isinstance(attendee, dict) and attendee.get("type") == "required"
        )
        if address
    ]


def _recipient_list(recipients):
    if not isinstance(recipients, list):
        return []
    return [
        address
        for address in (_smtp_address(recipient) for recipient in recipients)
        if address
    ]


def _message_text(body):
    if not isinstance(body, dict):
        return None
    content = body.get("content")
    # Graph sends "" for an empty body; legacy (EWS) indexes null.
    if not isinstance(content, str) or content == "":
        return None
    if body.get("contentType") == "text":
        return content
    return html_to_text(html=content)
