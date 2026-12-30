"""Record how the AWS SDK and the OTLP exporter take odd answers and settings, for pipecat/tracing/exporter_oracle_tests.blood.

Run with opentelemetry-sdk, opentelemetry-exporter-otlp-proto-http and botocore installed:

    python tools/oracle/tracing_exporter.py

Nothing leaves the machine: requests to S3 are answered before they are sent.
"""

import itertools
import json
import os
import time
from pathlib import Path

import botocore.session
import opentelemetry.exporter.otlp.proto.http._common as common
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from opentelemetry.exporter.otlp.common.http import _extract_retry_after
from opentelemetry.sdk.resources import Resource
from opentelemetry.util.re import parse_env_headers

time.sleep = lambda secs: None
OUT = Path(__file__).resolve().parents[2] / "testdata" / "tracing"
USUAL = "https://recs.s3.amazonaws.com us-east-1 false"
TAG = {"ETag": '"e"'}
MOVED = {"x-amz-bucket-region": "eu-west-1"}


def error(code: str, extra: str = "") -> str:
    prolog = '<?xml version="1.0"?>\n' if code == "InternalError" else ""
    return f'{prolog}<Error><Code>{code}</Code><Message>m</Message>{extra}</Error>'


def s3_case(op: str, answers: list, endpoint=None, token=None) -> dict:
    """Make one call. The last answer repeats."""
    client = botocore.session.get_session().create_client(
        "s3", region_name="us-east-1", endpoint_url=endpoint, aws_access_key_id="id", aws_secret_access_key="secret", aws_session_token=token,
        config=Config(request_checksum_calculation="when_required", response_checksum_validation="when_required"),
    )
    sent = []

    def answer(request, **kwargs):
        status, body, headers = answers[min(len(sent), len(answers) - 1)]

        class Raw:
            def stream(self, *a, **k):
                yield body.encode()

        given = {k.lower(): v.decode() if isinstance(v, bytes) else v for k, v in request.headers.items()}
        sent.append(f"{request.url.split('/k')[0]} {given['authorization'].split('/')[2]} {str('x-amz-security-token' in given).lower()}")
        return AWSResponse(request.url, status, headers, Raw())

    client.meta.events.register("before-send", answer)
    at = {"Bucket": "recs", "Key": "k"}
    try:
        # What `S3RecordingStorage` reads of each answer.
        if op == "put":
            client.put_object(**at, ContentType="audio/wav", Body=b"abc")
        elif op == "create":
            client.create_multipart_upload(**at, ContentType="audio/wav")["UploadId"]
        elif op == "part":
            client.upload_part(**at, UploadId="u", PartNumber=2, Body=b"abc")["ETag"]
        else:
            client.complete_multipart_upload(**at, UploadId="u", MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"e"'}]})
        failure = None
    except Exception as e:
        failure = str(e)
    case = {"op": op, "answers": [[s, b, sorted(h.items())] if h else [s, b] for s, b, h in answers], "endpoint": endpoint, "token": token, "error": failure}
    # Runs of the same request as one, with their number. "" is the usual one.
    runs = [["" if k == USUAL else k, len(list(g))] for k, g in itertools.groupby(sent)]
    return {k: v for k, v in case.items() if v is not None} | {"sent": runs}


def s3() -> list:
    fine = (200, "", {})
    cases = []
    for status, code in [
        (500, "InternalError"), (502, "x"), (503, "SlowDown"), (504, "x"), (429, "TooMany"), (408, "x"), (409, "OperationAborted"),
        (400, "RequestTimeout"), (400, "Throttling"), (400, "SlowDown"), (400, "BadDigest"), (403, "AccessDenied"),
        (403, "TooManyRequestsException"),
    ]:
        cases.append(s3_case("put", [(status, error(code), {}), fine]))
        if status == 503 or code == "Throttling":
            cases.append(s3_case("part", [(status, error(code), {})]))
    for status, body in [
        (500, ""), (404, ""), (403, "zz"), (503, "<html>x</html>"), (403, "<Error><Code/><Message/></Error>"), (403, "<Error><Message>q</Message></Error>"),
        (403, "<Error><Code>A</Code><Message>a &lt; b</Message></Error>"), (500, "<Error><Code>A</Code>"),
    ]:
        cases.append(s3_case("put", [(status, body, {})]))
    # Failures with status 200.
    for op in ["put", "create", "part", "complete"]:
        for body in ["", " ", "<Error/>", error("InternalError"), "<a><ETag>x</ETag>", "<a><UploadId>u</UploadId></a>", "<a><Error>x</Error></a>"]:
            cases.append(s3_case(op, [(200, body, TAG if op == "part" else {})]))
    cases.append(s3_case("part", [(200, "", {})]))
    # Buckets that are elsewhere.
    for status, code, extra, headers in [
        (301, "PermanentRedirect", "", MOVED), (307, "TemporaryRedirect", "", MOVED), (400, "AuthorizationHeaderMalformed", "<Region>ap-south-1</Region>", {}),
        (400, "IllegalLocationConstraintException", "", MOVED), (403, "AccessDenied", "", MOVED), (400, "BadRequest", "", MOVED),
        (301, "PermanentRedirect", "<Region>ap-south-1</Region>", MOVED),
    ]:
        for op in ["put", "complete"] if status == 301 else ["put"]:
            cases.append(s3_case(op, [(status, error(code, extra), headers), fine]))
    moved, busy = (301, error("PermanentRedirect"), MOVED), (503, error("SlowDown"), {})
    for answers in [[moved], [moved, busy], [busy, busy, moved, fine], [busy, moved, busy, fine], [(301, "", MOVED), fine]]:
        cases.append(s3_case("put", answers))
    cases.append(s3_case("put", [moved, fine], endpoint="https://s3.example.test"))
    cases.append(s3_case("put", [fine], token=""))
    cases.append(s3_case("put", [fine], token="t"))
    return cases


def headers() -> list:
    texts = [
        "authorization=Basic a%2Bb", "Authorization=Bearer%20a%2Bb", "a(b=1,c=2", "k=é", 'k=a"b', "k=a;b", "k=a\\b", "k= a b%20", " k\t=\tv ", "k%20x=1", "k=%ff",
        "a b=c", "k=a=b c%3D", "k=", "é=1", "k=a\tb", "K=%41,k=2", "%4B=1", "k=%", "k=%zz", "k=%20a%20", "{k}=1", "k@x=1", "^_`|~!#$&'*+-.=1", "k=\x7f",
    ]
    return [[t, sorted(parse_env_headers(t, liberal=True).items())] for t in texts]


def timeouts() -> list:
    out = []
    for own, general in [
        ("abc", "3"), ("", "3"), ("5", "3"), (" 7 ", "3"), ("-1", "3"), ("inf", "3"), ("1e400", "3"), ("+2", "3"), (".5", "3"), ("5.", "3"), ("", ""), ("", "x"),
    ]:
        os.environ["OTEL_EXPORTER_OTLP_TRACES_TIMEOUT"], os.environ["OTEL_EXPORTER_OTLP_TIMEOUT"] = own, general
        out.append([own, general, str(common._resolve_timeout("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT"))])
    return out


def retry_after() -> list:
    class Answer:
        def __init__(self, value):
            self.value = value

        def headers(self):
            return {"retry-after": self.value}

    values = ["-5", "1e300", "nan", "inf", "-inf", " 3 ", "0", "x", "+4", "1.5", ""]
    return [[v, _extract_retry_after(Answer(v))] for v in values]


def resources() -> list:
    out = []
    for text in ["", "a=b,team=x%20y, service.name=env , bad, =z,k=v=w,deployment.environment=prod,q=", "é=ü,a=1,a=2,=,,", "telemetry.sdk.name=mine,b= %20c"]:
        for name in ["pipecat", ""]:
            os.environ["OTEL_RESOURCE_ATTRIBUTES"] = text
            made = Resource.create({"service.name": name, "service.instance.id": "unknown", "deployment.environment": "development"})
            # What describes the SDK itself differs.
            kept = {k: v for k, v in made.attributes.items() if k not in ("telemetry.sdk.language", "telemetry.sdk.version")}
            out.append([text, name, sorted(kept.items())])
    return out


if __name__ == "__main__":
    value = {"s3": s3(), "headers": headers(), "timeouts": timeouts(), "retry_after": retry_after(), "resources": resources()}
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    (OUT / "exporter.json").write_text(text + "\n")
    print("exporter", len(text))
