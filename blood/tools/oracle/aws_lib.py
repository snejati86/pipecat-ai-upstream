"""What the AWS oracles share: AWS's documented example keys, a clock that stands still, and a transport for the AWS
SDKs that records what it is given and answers from a script. Nothing here opens a connection.
"""

import asyncio
import datetime as real
import types

from aws_sdk_signers import signers
from botocore import auth
from botocore.crt import auth as crt_auth
from smithy_http import tuples_to_fields
from smithy_http.aio import HTTPResponse

KEY = "AKIDEXAMPLE"
SECRET = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
TOKEN = "FwoGZXIvYXdzEXAMPLE//TOKEN+with/odd==chars"


class Clock:
    """Unix milliseconds for every module that signs."""

    def __init__(self, ms=1440938160000):  # 2015-08-30T12:36:00Z, the time of AWS's own test vectors
        self.ms = ms

    def now(self, tz=None):
        return real.datetime.fromtimestamp(self.ms // 1000, real.UTC).replace(
            microsecond=self.ms % 1000 * 1000, tzinfo=tz
        )

    def install(self, *modules):
        clock = self

        class Now(real.datetime):
            @classmethod
            def now(cls, tz=None):
                return clock.now(tz)

            @classmethod
            def utcnow(cls):
                return clock.now()

        shim = types.SimpleNamespace(**{n: getattr(real, n) for n in dir(real) if not n.startswith("__")})
        shim.datetime = Now
        signers.datetime = shim
        for module in modules:
            module.datetime = shim
        # `botocore` signs with the one or the other, depending on what is installed.
        for module in (auth, crt_auth):
            module.get_current_datetime = lambda remove_tzinfo=True: clock.now(None if remove_tzinfo else real.UTC)
        return self


class Body:
    """The bytes of a response, as they are given."""

    def __init__(self):
        self.data = b""
        self.ended = False
        self.broken = None
        self.more = asyncio.Event()

    def feed(self, data):
        self.data += data
        self.more.set()

    def end(self, broken=None):
        self.ended, self.broken = True, broken
        self.more.set()

    async def read(self, size=-1):
        while size < 0 or len(self.data) < size:
            if self.ended:
                if self.broken and not self.data:
                    raise self.broken
                break
            self.more.clear()
            await self.more.wait()
        size = len(self.data) if size < 0 else size
        out, self.data = self.data[:size], self.data[size:]
        return out

    async def close(self):
        self.end()


class Exchange:
    """One duplex request."""

    def __init__(self, request):
        self.request = request
        self.sent = []
        self.closed = False
        self.body = Body()
        self.answer = asyncio.get_event_loop().create_future()

    def head(self, status=200, headers=()):
        if not self.answer.done():
            self.answer.set_result(
                HTTPResponse(status=status, fields=tuples_to_fields(list(headers)), body=self.body)
            )

    def fail(self, error):
        self.answer.set_exception(error)

    def describe(self):
        r = self.request
        url = f"{r.destination.scheme}://{r.destination.netloc}{r.destination.path or ''}"
        if r.destination.query:
            url += "?" + r.destination.query
        return {
            "method": r.method,
            "url": url,
            "headers": {
                f.name.lower(): f.as_string() for f in r.fields if f.name.lower() not in ("user-agent",)
            },
        }


class Transport:
    """Stands in for `AWSCRTHTTPClient`."""

    SUPPORTS_DUPLEX_STREAMING = True
    TIMEOUT_EXCEPTIONS = (TimeoutError,)

    def __init__(self, on_open=None):
        self.exchanges = []
        self.on_open = on_open

    def __deepcopy__(self, memo):
        return self

    def get_error_info(self, exception, **kwargs):
        from smithy_core.interfaces import ClientErrorInfo

        return ClientErrorInfo(is_timeout_error=isinstance(exception, TimeoutError))

    async def send(self, request, *, request_config=None, **kwargs):
        exchange = Exchange(request)
        self.exchanges.append(exchange)

        async def pump():
            async for chunk in request.body:
                exchange.sent.append(chunk)
            exchange.closed = True

        exchange.pump = asyncio.ensure_future(pump())
        if self.on_open:
            self.on_open(exchange)
        return await exchange.answer


class HttpAnswer:
    """What aiobotocore reads a response from, as aiohttp's."""

    def __init__(self, url, status, headers, chunks):
        self.url, self.status, self.headers = url, status, headers
        self.chunks = chunks  # An async iterator of bytes.
        self.content = self

    async def read(self, size=-1):
        if not hasattr(self, "whole"):
            self.whole = b"".join([c async for c in self.chunks])
        size = len(self.whole) if size is None or size < 0 else size
        out, self.whole = self.whole[:size], self.whole[size:]
        return out

    async def iter_chunks(self):
        async for c in self.chunks:
            yield c, True

    def close(self):
        pass


def answer_with(respond):
    """Have every aiobotocore client ask `respond(request)`, a coroutine that gives an `HttpAnswer` or raises."""
    from aiobotocore.awsrequest import AioAWSResponse
    from aiobotocore.endpoint import AioEndpoint
    from botocore.compat import HTTPHeaders

    async def send(self, request):
        answer = await respond(request)
        headers = HTTPHeaders()
        for name, value in answer.headers.items():
            headers[name] = value
        answer.headers = headers
        return AioAWSResponse(request.url, answer.status, headers, answer)

    AioEndpoint._send = send


def shown_headers(request):
    """The headers of an aiobotocore request, but for those that only say which try it is."""
    headers = {k: v.decode() if isinstance(v, bytes) else v for k, v in request.headers.items()}
    return {k: v for k, v in headers.items() if not k.lower().startswith("amz-sdk")}
