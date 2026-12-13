#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

import aiohttp
from aiohttp import ClientResponseError
from connectors_sdk.logger import logger

from connectors.utils import (
    CacheWithTimeout,
    CancellableSleeps,
    RetryStrategy,
    get_base64_value,
    retryable,
)

RETRIES = 3
RETRY_INTERVAL = 2
CHAT_PAGE_SIZE = 50
MEETING_PAGE_SIZE = 300
# A listing whose first page fails with one of these statuses, or with a 404, is
# skipped: the app is not allowed to read it for this user (Zoom answers a missing
# scope with a 400) or the user no longer exists. Any other error, or any error
# after the first page, fails the sync.
SKIPPED_LISTING_STATUS_CODES = (400, 403)

if "OVERRIDE_URL" in os.environ:
    override_url = os.environ["OVERRIDE_URL"]
    BASE_URL = override_url
    BASE_AUTH_URL = override_url
else:
    BASE_URL = "https://api.zoom.us/v2"
    BASE_AUTH_URL = "https://zoom.us"

AUTH = (
    "{base_auth_url}/oauth/token?grant_type=account_credentials&account_id={account_id}"
)
APIS = {
    "USERS": "{base_url}/users?page_size={page_size}",
    "MEETINGS": "{base_url}/users/{user_id}/meetings?page_size={page_size}&type={meeting_type}",
    "PAST_MEETING": "{base_url}/past_meetings/{meeting_id}",
    "PAST_MEETING_PARTICIPANT": "{base_url}/past_meetings/{meeting_id}/participants?page_size={page_size}",
    "RECORDING": "{base_url}/users/{user_id}/recordings?page_size={page_size}&from={date_from}&to={date_to}",
    "CHANNEL": "{base_url}/chat/users/{user_id}/channels?page_size={page_size}",
    "CHAT": "{base_url}/chat/users/{user_id}/messages?page_size={page_size}&search_key=%20&search_type={chat_type}&from={date_from}&to={date_to}",
}


def format_recording_date(date):
    return date.strftime("%Y-%m-%d")


def format_chat_date(date):
    return date.strftime("%Y-%m-%dT%H:%M:%SZ")


class TokenError(Exception):
    pass


class ZoomResourceNotFound(Exception):
    pass


def is_unavailable_listing(exception):
    if isinstance(exception, ZoomResourceNotFound):
        return True
    return (
        isinstance(exception, ClientResponseError)
        and exception.status in SKIPPED_LISTING_STATUS_CODES
    )


class ZoomAPIToken:
    def __init__(self, http_session, configuration, logger_):
        self._http_session = http_session
        self._token_cache = CacheWithTimeout()
        self._logger = logger_
        self.account_id = configuration["account_id"]
        self.client_id = configuration["client_id"]
        self.client_secret = configuration["client_secret"]

    def set_logger(self, logger_):
        self._logger = logger_

    async def get(self, is_cache=True):
        cached_value = self._token_cache.get_value() if is_cache else None

        if cached_value:
            return cached_value

        now = datetime.utcnow()
        access_token, expires_in = await self._fetch_token()
        self._token_cache.set_value(access_token, now + timedelta(seconds=expires_in))

        return access_token

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def _fetch_token(self):
        self._logger.debug("Generating access token.")
        url = AUTH.format(base_auth_url=BASE_AUTH_URL, account_id=self.account_id)
        content = f"{self.client_id}:{self.client_secret}"
        base64_credentials = get_base64_value(content=content.encode("utf-8"))
        request_headers = {
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Authorization": f"Basic {base64_credentials}",
        }

        try:
            async with self._http_session.post(
                url=url, headers=request_headers
            ) as response:
                json_response = await response.json()
                return json_response.get("access_token"), json_response.get(
                    "expires_in", 3599
                )
        except Exception as exception:
            msg = f"Error while generating access token. Exception {exception}."
            raise TokenError(msg) from exception


class ZoomAPISession:
    def __init__(self, http_session, api_token, logger_):
        self._sleeps = CancellableSleeps()
        self._logger = logger_

        self._http_session = http_session
        self._api_token = api_token

    def set_logger(self, logger_):
        self._logger = logger_

    def close(self):
        self._sleeps.cancel()

    @asynccontextmanager
    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
        skipped_exceptions=ZoomResourceNotFound,
    )
    async def _get(self, absolute_url):
        try:
            token = await self._api_token.get()
            headers = {
                "authorization": f"Bearer {token}",
                "content-type": "application/json",
            }

            async with self._http_session.get(
                url=absolute_url, headers=headers
            ) as response:
                yield response
        except ClientResponseError as exception:
            if exception.status == 401:
                await self._api_token.get(is_cache=False)
                raise
            elif exception.status == 404:
                msg = "Resource Not Found"
                raise ZoomResourceNotFound(msg) from exception
            else:
                raise
        except Exception:
            raise

    async def fetch(self, url):
        try:
            async with self._get(absolute_url=url) as response:
                return await response.json()
        except Exception as exception:
            self._logger.warning(
                f"Data for {url} is being skipped. Error: {exception}."
            )

    async def content(self, url):
        try:
            async with self._get(absolute_url=url) as response:
                return await response.read()
        except Exception as exception:
            self._logger.warning(
                f"Content for {url} is being skipped. Error: {exception}."
            )

    async def scroll(self, url):
        scroll_url = url

        while True:
            try:
                async with self._get(absolute_url=scroll_url) as page:
                    response = await page.json()
            except Exception as exception:
                is_first_page = scroll_url == url
                if not (is_first_page and is_unavailable_listing(exception)):
                    # Ending the listing here would end the sync with only part of
                    # it, and a full sync then deletes the rest from the index.
                    self._logger.error(
                        f"Something went wrong while fetching {scroll_url}. Error: {exception}"
                    )
                    raise
                self._logger.warning(
                    f"Data for {url} is being skipped. Error: {exception}."
                )
                break

            if not response:
                break

            yield response

            if next_page_token := response.get("next_page_token", None):
                scroll_url = f"{url}&next_page_token={next_page_token}"
            else:
                break


class ZoomClient:
    def __init__(self, configuration):
        self._sleeps = CancellableSleeps()
        self._logger = logger

        self.configuration = configuration
        self.http_session = aiohttp.ClientSession(raise_for_status=True)

        self.api_token = ZoomAPIToken(
            http_session=self.http_session,
            configuration=configuration,
            logger_=self._logger,
        )
        self.api_client = ZoomAPISession(
            http_session=self.http_session,
            api_token=self.api_token,
            logger_=self._logger,
        )

    def set_logger(self, logger_):
        self._logger = logger_
        self.api_token.set_logger(self._logger)
        self.api_client.set_logger(self._logger)

    async def close(self):
        await self.http_session.close()
        self.api_client.close()

    async def get_users(self):
        url = APIS["USERS"].format(base_url=BASE_URL, page_size=MEETING_PAGE_SIZE)
        async for users in self.api_client.scroll(url=url):
            for user in users.get("users", []) or []:
                yield user

    async def get_meetings(self, user_id, meeting_type):
        url = APIS["MEETINGS"].format(
            base_url=BASE_URL,
            user_id=user_id,
            meeting_type=meeting_type,
            page_size=MEETING_PAGE_SIZE,
        )
        async for meetings in self.api_client.scroll(url=url):
            for meeting in meetings.get("meetings", []) or []:
                yield meeting

    async def get_past_meeting(self, meeting_id):
        url = APIS["PAST_MEETING"].format(base_url=BASE_URL, meeting_id=meeting_id)
        return await self.api_client.fetch(url=url)

    async def get_past_meeting_participants(self, meeting_id):
        url = APIS["PAST_MEETING_PARTICIPANT"].format(
            base_url=BASE_URL, meeting_id=meeting_id, page_size=MEETING_PAGE_SIZE
        )
        async for participants in self.api_client.scroll(url=url):
            for participant in participants.get("participants", []) or []:
                yield participant

    async def get_recordings(self, user_id):
        # Zoom recording does not retrieve data that is more than 4 months old.
        end_date = datetime.utcnow()
        for _ in range(self.configuration["recording_age"]):
            start_date = end_date + timedelta(days=-30)
            url = APIS["RECORDING"].format(
                base_url=BASE_URL,
                user_id=user_id,
                date_from=format_recording_date(date=start_date),
                date_to=format_recording_date(date=end_date),
                page_size=MEETING_PAGE_SIZE,
            )
            async for recordings in self.api_client.scroll(url=url):
                for recording in recordings.get("meetings", []) or []:
                    yield recording
            end_date = start_date

    async def get_channels(self, user_id):
        url = APIS["CHANNEL"].format(
            base_url=BASE_URL, user_id=user_id, page_size=CHAT_PAGE_SIZE
        )
        async for channels in self.api_client.scroll(url=url):
            for channel in channels.get("channels", []) or []:
                yield channel

    async def get_chats(self, user_id, chat_type):
        # Zoom chat does not retrieve data that is more than 6 months old.
        end_date = datetime.utcnow()
        start_date = end_date + timedelta(days=-180)
        url = APIS["CHAT"].format(
            base_url=BASE_URL,
            user_id=user_id,
            chat_type=chat_type,
            date_from=format_chat_date(date=start_date),
            date_to=format_chat_date(date=end_date),
            page_size=CHAT_PAGE_SIZE,
        )
        async for chats in self.api_client.scroll(url=url):
            for chat in chats.get("messages", []) or []:
                yield chat

    async def get_file_content(self, download_url):
        content = await self.api_client.content(url=download_url)
        yield content
