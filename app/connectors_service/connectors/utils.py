#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import base64
import functools
import importlib
import inspect
import re
import secrets
import ssl
import string
import time
import urllib.parse
from copy import deepcopy
from datetime import datetime, timedelta
from enum import Enum
from functools import cache

import dateutil.parser as parser
import pytz
import tzcron
from bs4 import BeautifulSoup
from connectors_sdk.logger import logger
from connectors_sdk.utils import iso_utc, with_utc_tz
from pympler import asizeof

ACCESS_CONTROL_INDEX_PREFIX = ".search-acl-filter-"

# Regular expression pattern to match a basic email format (no whitespace, valid domain)
EMAIL_REGEX_PATTERN = r"^\S+@\S+\.\S+$"

# Regular expression pattern to match HTTPS URLs only
HTTPS_URL_PATTERN = r"^https://.*"


def parse_datetime_string(datetime):
    return parser.parse(datetime)


def next_run(quartz_definition, now):
    """Returns the datetime in UTC timezone of the next run."""
    # Year is optional and is never present.
    _, minutes, hours, day_of_month, month, day_of_week, year = (
        quartz_definition.split(" ") + [None]
    )[:7]

    # Day of week is 1-7 starting from Sunday in Quartz and from Monday in regular Cron, adjust
    # Days before: 1 - SUN, 2 - MON ... 7 - SAT
    # Days after: 1 - MON, 2 - TUE ... 7 - SUN
    if day_of_week.isnumeric():
        day_of_week = (int(day_of_week) - 2) % 7 + 1

    if not year:
        year = "*"

    # tzcron always expects year
    repackaged_definition = (
        f"{minutes} {hours} {day_of_month} {month} {day_of_week} {year}"
    )

    # ? comes from Quartz Cron, regular cron doesn't handle it well
    repackaged_definition = repackaged_definition.replace("?", "*")

    schedule = tzcron.Schedule(repackaged_definition, pytz.utc, now)

    next_occurrence = next(schedule)
    return with_utc_tz(next_occurrence)


INVALID_CHARS = "\\", "/", "*", "?", '"', "<", ">", "|", " ", ",", "#"
INVALID_PREFIX = "_", "-", "+"
INVALID_NAME = "..", "."


class InvalidIndexNameError(ValueError):
    pass


def validate_index_name(name):
    for char in INVALID_CHARS:
        if char in name:
            msg = f"Invalid character {char}"
            raise InvalidIndexNameError(msg)

    if name.startswith(INVALID_PREFIX):
        msg = f"Invalid prefix {name[0]}"
        raise InvalidIndexNameError(msg)

    if name in INVALID_NAME:
        msg = "Can't use that name"
        raise InvalidIndexNameError(msg)

    if not name.islower():
        msg = "Must be lowercase"
        raise InvalidIndexNameError(msg)

    return name


class CancellableSleeps:
    def __init__(self):
        self._sleeps = set()

    async def sleep(self, delay, result=None, *, loop=None):
        async def _sleep(delay, result=None, *, loop=None):
            coro = asyncio.sleep(delay, result=result)
            task = asyncio.ensure_future(coro)
            self._sleeps.add(task)
            try:
                return await task
            except asyncio.CancelledError:
                logger.debug("Sleep canceled")
                raise
            finally:
                self._sleeps.remove(task)

        await _sleep(delay, result=result, loop=loop)

    def cancel(self, sig=None):
        if sig:
            logger.debug(f"Caught {sig}. Cancelling sleeps...")
        else:
            logger.debug("Cancelling sleeps...")

        for task in self._sleeps:
            task.cancel()


def get_size(ob):
    """Returns size in Bytes"""
    return asizeof.asizeof(ob)


def get_base64_value(content):
    """
    Returns the converted file passed into a base64 encoded value
    Args:
           content (byte): Object content in bytes
    """
    return base64.b64encode(content).decode("utf-8")


def decode_base64_value(content):
    """
    Decodes the base64 encoded content
    Args:
           content (string): base64 encoded content
    """
    return base64.b64decode(content)


class MemQueue(asyncio.Queue):
    def __init__(
        self, maxsize=0, maxmemsize=0, refresh_interval=1.0, refresh_timeout=60
    ):
        super().__init__(maxsize)
        self.maxmemsize = maxmemsize
        self.refresh_interval = refresh_interval
        self._current_memsize = 0
        self.refresh_timeout = refresh_timeout

    def qmemsize(self):
        return self._current_memsize

    def _get(self):
        item_size, item = self._queue.popleft()  # pyright: ignore
        self._current_memsize -= item_size
        return item_size, item

    def _put(self, item):
        self._current_memsize += item[0]  # pyright: ignore
        self._queue.append(item)  # pyright: ignore

    def full(self, next_item_size=0):
        full_by_numbers = super().full()

        if full_by_numbers:
            return True

        # Fun stuff here: if we don't have anything in-memory
        # then it's okay to put any object inside - it's already in memory
        # so we won't overload memory too much
        if self._current_memsize == 0:
            return False

        return self._current_memsize + next_item_size >= self.maxmemsize

    async def _putter_timeout(self, putter):
        """This coroutine will set the result of the putter to QueueFull when a certain timeout it reached."""
        start = time.time()
        while not putter.done():
            elapsed_time = time.time() - start
            if elapsed_time >= self.refresh_timeout:
                putter.set_result(
                    asyncio.QueueFull(
                        f"MemQueue has been full for {round(elapsed_time, 4)}s. while timeout is {self.refresh_timeout}s."
                    )
                )
                return
            logger.debug("Queue Full")
            await asyncio.sleep(self.refresh_interval)

    async def put(self, item):
        item_size = get_size(item)

        # This block is taken from the original put() method but with two
        # changes:
        #
        # 1/ full() takes the new item size to decide if we're going over the
        #    max size, so we do a single call on `get_size` per item
        #
        # 2/ when the putter is done, we check if the result is QueueFull.
        #    if it's the case, we re-raise it here
        while self.full(item_size):
            #
            # self._putter is a deque used as a FIFO queue by asyncio.Queue.
            #
            # Every time a item is to be added in a full queue, a future (putter)
            # is added at the end of that deque. A `get` call on the queue will remove the
            # fist element in that deque and set the future result, and this
            # will unlock the corresponding put() call here.
            #
            # This mechanism ensures that we serialize put() calls when the queue is full.
            putter = self._get_loop().create_future()  # pyright: ignore
            putter_timeout = self._get_loop().create_task(  # pyright: ignore
                self._putter_timeout(putter)
            )
            self._putters.append(putter)  # pyright: ignore
            try:
                result = await putter
                if isinstance(result, asyncio.QueueFull):
                    raise result
            except:  # NOQA
                putter.cancel()  # Just in case putter is not done yet.
                try:
                    # Clean self._putters from canceled putters.
                    self._putters.remove(putter)  # pyright: ignore
                except ValueError:
                    # The putter could be removed from self._putters by a
                    # previous get_nowait call.
                    pass
                if not self.full() and not putter.cancelled():
                    # We were woken up by get_nowait(), but can't take
                    # the call.  Wake up the next in line.
                    self._wakeup_next(self._putters)  # pyright: ignore
                raise
            finally:
                # The timeout sleeps between its checks, a put that got its slot does not wait for that.
                putter_timeout.cancel()

        super().put_nowait((item_size, item))

    def clear(self):
        while not self.empty():
            # Depending on your program, you may want to
            # catch QueueEmpty
            self.get_nowait()
            self.task_done()

    def put_nowait(self, item):
        item_size = get_size(item)
        if self.full(item_size):
            msg = f"Queue is full: attempting to add item of size {item_size} bytes while {self.maxmemsize - self._current_memsize} free bytes left."
            raise asyncio.QueueFull(msg)
        super().put_nowait((item_size, item))


class NonBlockingBoundedSemaphore(asyncio.BoundedSemaphore):
    """A bounded semaphore with non-blocking acquire implementation.

    This introduces a new try_acquire method, which will return if it can't acquire immediately.
    """

    def try_acquire(self):
        if self.locked():
            return False

        self._value -= 1
        return True


class ConcurrentTasks:
    """Async task manager.

    Can be used to trigger concurrent async tasks with a maximum
    concurrency value.

    - `max_concurrency`: max concurrent tasks allowed, default: 5
    Examples:

        # create a task pool with the default max concurrency
        task_pool = ConcurrentTasks()

        # put a task into pool
        # it will block until the task was put successfully
        task = await task_pool.put(coroutine)

        # put a task without blocking
        # it will try to put the task, and return None if it can't be put immediately
        task = task_pool.try_put(coroutine)

        # call join to wait for all tasks in pool to complete
        # this is not required to execute the tasks in pool
        # a task will be automatically scheduled to execute once it's put successfully
        # call join() only when you need to do something after all tasks in pool complete
        await task_pool.join()
    """

    def __init__(self, max_concurrency=5):
        self.tasks = []
        self._sem = NonBlockingBoundedSemaphore(max_concurrency)
        # Retain failures after finished tasks are removed from self.tasks.
        self._errors = []

    def __len__(self):
        return len(self.tasks)

    def _callback(self, task):
        self.tasks.remove(task)
        self._sem.release()
        if task.cancelled():
            logger.error(
                f"Task {task.get_name()} was cancelled",
            )
        elif task.exception():
            self._errors.append(task.exception())
            logger.error(
                f"Exception found for task {task.get_name()}", exc_info=task.exception()
            )

    def _add_task(self, coroutine, name=None):
        task = asyncio.create_task(coroutine(), name=name)
        self.tasks.append(task)
        # _callback will be executed when the task is done,
        # i.e. the wrapped coroutine either returned a value, raised an exception, or the Task was cancelled.
        # Ref: https://docs.python.org/3/library/asyncio-task.html#asyncio.Task.done
        task.add_done_callback(functools.partial(self._callback))
        return task

    async def put(self, coroutine, name=None):
        """Adds a coroutine for immediate execution.

        If the number of running tasks reach `max_concurrency`, this
        function will block and wait for a free slot.
        """
        await self._sem.acquire()
        return self._add_task(coroutine, name=name)

    def try_put(self, coroutine, name=None):
        """Tries to add a coroutine for immediate execution.

        If the number of running tasks reach `max_concurrency`, this
        function return a None task immediately
        """

        if self._sem.try_acquire():
            return self._add_task(coroutine, name=name)
        return None

    async def join(self, raise_on_error=False):
        """Wait for all tasks to finish."""
        try:
            await asyncio.gather(*self.tasks, return_exceptions=(not raise_on_error))
        except:
            self.cancel()
            self._errors.clear()
            raise

        if raise_on_error and self._errors:
            error = self._errors[0]
            self._errors.clear()
            self.cancel()
            raise error

        self._errors.clear()

    def raise_any_exception(self):
        if self._errors:
            error = self._errors[0]
            self._errors.clear()
            self.cancel()
            raise error

        for task in self.tasks:
            if task.done() and not task.cancelled():
                if task.exception():
                    logger.error(
                        f"Exception found for task {task.get_name()}: {task.exception()}",
                    )
                    self.cancel()  # cancel all the pending tasks
                    raise task.exception()

    def cancel(self):
        """Cancels all tasks"""
        for task in self.tasks:
            task.cancel()


class RetryStrategy(Enum):
    CONSTANT = 0
    LINEAR_BACKOFF = 1
    EXPONENTIAL_BACKOFF = 2


class UnknownRetryStrategyError(Exception):
    pass


sleeps_for_retryable = CancellableSleeps()


def retryable(
    retries=3,
    interval=1.0,
    strategy=RetryStrategy.LINEAR_BACKOFF,
    skipped_exceptions=None,
):
    def wrapper(func):
        if skipped_exceptions is None:
            processed_skipped_exceptions = []
        elif not isinstance(skipped_exceptions, list):
            processed_skipped_exceptions = [skipped_exceptions]
        else:
            processed_skipped_exceptions = skipped_exceptions

        if inspect.isasyncgenfunction(func):
            return retryable_async_generator(
                func, retries, interval, strategy, processed_skipped_exceptions
            )
        elif inspect.iscoroutinefunction(func):
            return retryable_async_function(
                func, retries, interval, strategy, processed_skipped_exceptions
            )
        elif inspect.isfunction(func):
            return retryable_sync_function(
                func, retries, interval, strategy, processed_skipped_exceptions
            )
        else:
            msg = f"Retryable decorator is not implemented for {func.__class__}."
            raise NotImplementedError(msg)

    return wrapper


def retryable_async_function(func, retries, interval, strategy, skipped_exceptions):
    @functools.wraps(func)
    async def wrapped(*args, **kwargs):
        retry = 1
        while retry <= retries:
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                if retry >= retries or e.__class__ in skipped_exceptions:
                    raise e
                logger.debug(
                    f"Retrying ({retry} of {retries}) with interval: {interval} and strategy: {strategy.name}"
                )
                await sleeps_for_retryable.sleep(
                    time_to_sleep_between_retries(strategy, interval, retry)
                )
                retry += 1

    return wrapped


def retryable_async_generator(func, retries, interval, strategy, skipped_exceptions):
    @functools.wraps(func)
    async def wrapped(*args, **kwargs):
        retry = 1
        while retry <= retries:
            try:
                async for item in func(*args, **kwargs):
                    yield item
                break
            except Exception as e:
                if retry >= retries or e.__class__ in skipped_exceptions:
                    raise e

                logger.debug(
                    f"Retrying ({retry} of {retries}) with interval: {interval} and strategy: {strategy.name}"
                )
                await sleeps_for_retryable.sleep(
                    time_to_sleep_between_retries(strategy, interval, retry)
                )
                retry += 1

    return wrapped


def retryable_sync_function(func, retries, interval, strategy, skipped_exceptions):
    @functools.wraps(func)
    def wrapped(*args, **kwargs):
        retry = 1
        while retry <= retries:
            try:
                return func(*args, **kwargs)
            except Exception as e:
                if retry >= retries or e.__class__ in skipped_exceptions:
                    raise e
                logger.debug(
                    f"Retrying ({retry} of {retries}) with interval: {interval} and strategy: {strategy.name}"
                )
                time.sleep(time_to_sleep_between_retries(strategy, interval, retry))
                retry += 1

    return wrapped


def time_to_sleep_between_retries(strategy, interval, retry):
    match strategy:
        case RetryStrategy.CONSTANT:
            return interval
        case RetryStrategy.LINEAR_BACKOFF:
            return interval * retry
        case RetryStrategy.EXPONENTIAL_BACKOFF:
            return interval**retry
        case _:
            raise UnknownRetryStrategyError()


def ssl_context(certificate):
    """Convert string to pem format and create a SSL context

    Args:
        certificate (str): certificate in string format

    Returns:
        ssl_context: SSL context with certificate
    """
    certificate = get_pem_format(certificate)
    ctx = ssl.create_default_context()
    ctx.load_verify_locations(cadata=certificate)
    return ctx


def url_encode(original_string):
    """Performs encoding on the objects
    containing special characters in their url, and
    replaces single quote with two single quote since quote
    is treated as an escape character

    Args:
        original_string(string): String containing special characters

    Returns:
        encoded_string(string): Parsed string without single quotes
    """
    return urllib.parse.quote(original_string, safe="'")


def evaluate_timedelta(seconds, time_skew=0):
    """Adds seconds to the current utc time.

    Args:
        seconds (int): Number of seconds to add in current time
        time_skew (int): Time of clock skew. Defaults to 0
    """
    modified_time = datetime.utcnow() + timedelta(seconds=seconds)
    # account for clock skew
    modified_time -= timedelta(seconds=time_skew)
    return iso_utc(when=modified_time)


def is_expired(expires_at):
    """Compares the given time with present time

    Args:
        expires_at (datetime): Time to check if expired.
    """
    # Recreate in case there's no expires_at present
    if expires_at is None:
        return True
    return datetime.utcnow() >= expires_at


def get_pem_format(key, postfix="-----END CERTIFICATE-----"):
    """Convert a key/certificate into PEM format.

    Handles both formats users provide:

    * Single-line, where PEM newlines were replaced by spaces: reflowed back
      into newlines.
    * Already multi-line PEM: only whitespace-normalized, since reflowing would
      break the space inside the BEGIN/END markers.

    Args:
        key (str): Key/certificate in raw format.
        postfix (str): PEM footer used to detect single-line blocks.

    Returns:
        string: PEM format

    Example:
        key = "-----BEGIN PRIVATE KEY----- PrivateKey -----END PRIVATE KEY-----"
        postfix = "-----END PRIVATE KEY-----"
        pem_format = "-----BEGIN PRIVATE KEY-----
                    PrivateKey
                    -----END PRIVATE KEY-----"
    """
    key = key.strip()

    # Already multi-line: normalize whitespace instead of reflowing, which would
    # break the space inside the BEGIN/END markers.
    if "\n" in key:
        return "\n".join(line.strip() for line in key.splitlines() if line.strip())

    pem_format = ""
    reverse_split = postfix.count(" ")
    if key.count(postfix) == 1:
        key = key.replace(" ", "\n")
        key = " ".join(key.split("\n", reverse_split))
        key = " ".join(key.rsplit("\n", reverse_split))
        pem_format = key
    elif key.count(postfix) > 1:
        for cert in key.split(postfix)[:-1]:
            cert = cert.strip() + "\n" + postfix
            cert = cert.replace(" ", "\n")
            cert = " ".join(cert.split("\n", reverse_split))
            cert = " ".join(cert.rsplit("\n", reverse_split))
            pem_format += cert + "\n"
    return pem_format


def truncate_id(_id):
    """Truncate ID of an object.

    We cannot guarantee that connector returns small IDs.
    In some places in our code we log IDs and if the ID is
    too big, these lines become unreadable.

    This function can help - it truncates the ID to not
    overwhelm the logging system and still have somewhat
    readable error messages.

    Args:
    _id (str): ID of an object to truncate.
    """

    if len(_id) > 20:
        return _id[:8] + "..." + _id[-8:]

    return _id


def has_duplicates(strings_list):
    seen = set()
    for s in strings_list:
        if s in seen:
            return True
        seen.add(s)
    return False


def filter_nested_dict_by_keys(key_list, source_dict):
    """Filters a nested dict by the keys of the sub-level dict.
    This is used for checking if any configuration fields are missing properties.

    Args:
        key_list (list): list of keys to compare against nested dict keys
        source_dict (dict): a nested dict

    Returns a filtered nested dict.
    """
    filtered_dict = {}

    for top_key, nested_dict in source_dict.items():
        if key_list - nested_dict.keys():
            filtered_dict[top_key] = nested_dict

    return filtered_dict


def deep_merge_dicts(base_dict, new_dict):
    """Deep merges two nested dicts.

    Args:
        base_dict (dict): dict that will be overwritten
        new_dict (dict): dict to be merged in

    Returns a merged nested dict.
    """
    for key in new_dict:
        if (
            key in base_dict
            and isinstance(base_dict[key], dict)
            and isinstance(new_dict[key], dict)
        ):
            deep_merge_dicts(base_dict[key], new_dict[key])
        else:
            base_dict[key] = new_dict[key]

    return base_dict


class CacheWithTimeout:
    """Structure to store an value that needs to expire. Some sort of L1 cache.

    Example of usage:

    cache = CacheWithTimeout()
    cache.set_value(50, datetime.datetime.now() + datetime.timedelta(5)
    value = cache.get() # 50
    sleep(5)
    value = cache.get() # None
    """

    def __init__(self):
        self._value = None
        self._expiration_date = None

    def get_value(self):
        """Get the value that's stored inside if it hasn't expired.

        If the expiration_date is past due, None is returned instead.
        """
        if self._value:
            if not is_expired(self._expiration_date):
                return self._value

        self._value = None

        return None

    def set_value(self, value, expiration_date):
        """Set the value in the cache with expiration date.

        Once expiration_date is past due, the value will be lost.
        """
        self._value = value
        self._expiration_date = expiration_date


def html_to_text(html):
    if not html:
        return html
    try:
        return BeautifulSoup(html, "lxml").get_text(separator="\n")
    except Exception:
        # TODO: figure out which exceptions can be thrown
        # we actually don't want to raise, just fall back to bs4
        return BeautifulSoup(html, features="html.parser").get_text(separator="\n")


async def aenumerate(asequence, start=0):
    i = start
    async for elem in asequence:
        try:
            yield i, elem
        finally:
            i += 1


def iterable_batches_generator(iterable, batch_size):
    """Iterate over an iterable in batches.

    If the batch size is bigger than the number of remaining elements then all remaining elements will be returned.

    Args:
        iterable (iter): iterable (for example a list)
        batch_size (int): size of the returned batches

    Yields:
        batch (slice of the iterable): batch of size `batch_size`
    """

    num_items = len(iterable)
    for idx in range(0, num_items, batch_size):
        yield iterable[idx : min(idx + batch_size, num_items)]


def dict_slice(hsh, keys, default=None):
    """
    Slice a dict by a subset of its keys.
    :param hsh: The input dictionary to slice
    :param keys: The desired keys from that dictionary. If any key is not present in hsh, the default value will be stored in the result.
    :return: A new dict with only the subset of keys
    """
    return {k: hsh.get(k, default) for k in keys}


def base64url_to_base64(string):
    if string is None:
        return string

    if len(string) == 0:
        return ""

    string = string.replace("-", "+")
    return string.replace("_", "/")


def validate_email_address(email_address):
    """Validates an email address against a regular expression.
    This method does not include any remote check against an SMTP server for example."""

    # non None values indicate a match
    return re.fullmatch(EMAIL_REGEX_PATTERN, email_address) is not None


def func_human_readable_name(func):
    if isinstance(func, functools.partial):
        return func.func.__name__

    try:
        return func.__name__
    except AttributeError:
        return str(func)


def sanitize(doc):
    if doc["_id"]:
        # guarantee that IDs are strings, and not numeric
        doc["_id"] = str(doc["_id"])
        doc["id"] = doc["_id"]

    return doc


class Counters:
    """
    A utility to provide code readability to managing a collection of counts
    """

    def __init__(self):
        self._storage = {}

    def increment(self, key, value=1, namespace=None):
        if namespace:
            key = f"{namespace}.{key}"
        self._storage[key] = self._storage.get(key, 0) + value

    def get(self, key) -> int:
        return self._storage.get(key, 0)

    def to_dict(self):
        return deepcopy(self._storage)


class TooManyErrors(Exception):
    pass


class SlidingCounter:
    """Counts events over the last `window` seconds, in `buckets` steps."""

    def __init__(self, window, buckets=30):
        self._width = max(window / buckets, 0.001)
        self._buckets = buckets
        self._counts = {}

    def _bucket(self):
        current = int(time.monotonic() / self._width)
        oldest = current - self._buckets
        for bucket in [b for b in self._counts if b <= oldest]:
            del self._counts[bucket]
        return current

    def add(self, count=1):
        bucket = self._bucket()
        self._counts[bucket] = self._counts.get(bucket, 0) + count

    def total(self):
        self._bucket()
        return sum(self._counts.values())


class WindowedErrorMonitor:
    """Error monitor for syncs that skip and record rejected documents, some of which never end.

    It raises `TooManyErrors` when more than `max_total_errors` operations failed within
    `error_window_seconds` and they are more than `max_error_rate` of the operations in
    that time. Failures further back do not count.
    """

    def __init__(
        self,
        enabled=True,
        max_total_errors=1000,
        max_error_rate=0.15,
        error_window_seconds=300,
        **_,
    ):
        self.enabled = enabled
        self.max_total_errors = max_total_errors
        self.max_error_rate = max_error_rate
        self.error_window_seconds = error_window_seconds
        self._errors = SlidingCounter(error_window_seconds)
        self._operations = SlidingCounter(error_window_seconds)
        self.total_success_count = 0
        self.total_error_count = 0

    def track_success(self):
        self.total_success_count += 1
        self._operations.add()

    def track_error(self, error):
        self.total_error_count += 1
        self._operations.add()
        self._errors.add()
        if not self.enabled:
            return

        errors = self._errors.total()
        operations = self._operations.total()
        if errors > self.max_total_errors and errors > self.max_error_rate * operations:
            msg = (
                f"Elasticsearch rejected {errors} of {operations} operations in the last {self.error_window_seconds} seconds, "
                f"more than {self.max_total_errors} and more than {self.max_error_rate:.0%}. Last error: {error}"
            )
            raise TooManyErrors(msg) from error


class ErrorMonitor:
    def __init__(
        self,
        enabled=True,
        max_total_errors=1000,
        max_consecutive_errors=10,
        max_error_rate=0.15,
        error_window_size=100,
        error_queue_size=10,
    ):
        # When disabled, only track errors
        self.enabled = enabled

        self.max_error_rate = max_error_rate
        self.error_window_size = error_window_size
        self.error_window = [False] * error_window_size
        self.error_window_index = 0

        self.error_queue = []
        self.error_queue_size = error_queue_size

        self.consecutive_error_count = 0
        self.max_consecutive_errors = max_consecutive_errors

        self.max_total_errors = max_total_errors
        self.total_success_count = 0
        self.total_error_count = 0

    def track_success(self):
        self.consecutive_error_count = 0
        self.total_success_count += 1
        self._update_error_window(False)

    def track_error(self, error):
        self.total_error_count += 1
        self.consecutive_error_count += 1

        self.error_queue.append(error)

        if len(self.error_queue) > self.error_queue_size:
            self.error_queue.pop(0)

        self._update_error_window(True)
        self.last_error = error

        self._raise_if_necessary()

    def _update_error_window(self, value):
        # We keep the errors array of the size self.error_window_size this way, imagine self.error_window_size = 5
        # Error array inits as falses:
        # [ false, false, false, false, false ]
        # Third document raises an error:
        # [ false, false, true,  false, false ]
        #                 ^^^^
        #                 2 % 5 == 2
        # Fifth document raises an error:
        # [ false, false, true,  false, true  ]
        #                               ^^^^
        #                               4 % 5 == 4
        # Sixth document raises an error:
        # [ true, false, true,   false, true  ]
        #   ^^^^
        #   5 % 5 == 0
        #
        # Eigth document is successful:
        # [ true, false, false,  false, true  ]
        #                ^^^^^
        #                7 % 5 == 2
        # And so on.
        self.error_window[self.error_window_index] = value
        self.error_window_index = (self.error_window_index + 1) % self.error_window_size

    def _error_window_error_rate(self):
        if self.error_window_size == 0:
            return 0

        errors = list(filter(lambda x: x is True, self.error_window))

        error_rate = len(errors) / self.error_window_size

        return error_rate

    def _raise_if_necessary(self):
        if not self.enabled:
            return

        if self.consecutive_error_count > self.max_consecutive_errors:
            msg = f"Exceeded maximum consecutive errors - saw {self.consecutive_error_count} errors in a row. Last error: {self.last_error}"
            raise TooManyErrors(msg) from self.last_error
        elif self.total_error_count > self.max_total_errors:
            msg = f"Exceeded maximum total error count - saw {self.total_error_count} errors. Last error: {self.last_error}"
            raise TooManyErrors(msg) from self.last_error
        elif self.error_window_size > 0:
            error_rate = self._error_window_error_rate()
            if error_rate > self.max_error_rate:
                msg = f"Exceeded maximum error ratio of {self.max_error_rate} for last {self.error_window_size} operations. Last error: {self.last_error}"
                raise TooManyErrors(msg) from self.last_error


def generate_random_id(length=4):
    return "".join(
        secrets.choice(string.ascii_letters + string.digits) for _ in range(length)
    )


@cache
def get_source_klass(fqn):
    """Converts a Fully Qualified Name into a class instance."""
    module_name, klass_name = fqn.split(":")
    logger.debug(f"Importing module {module_name}")
    module = importlib.import_module(module_name)
    return getattr(module, klass_name)


def get_source_klasses(config):
    """Returns an iterator of all registered sources."""
    for fqn in config["sources"].values():
        yield get_source_klass(fqn)
