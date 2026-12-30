"""Record upstream's redaction, origin and address checks for the `pipecat.extensions` tests.

    python -I tools/oracle/extensions_helpers.py testdata/extensions/helpers.json

The file holds `redaction` [text, redacted] pairs, `addresses` [address, whether it is global] pairs, `hosts` [url,
host] pairs and `networks` [network, address, whether it holds it; null for a network upstream rejects].
"""

import ipaddress
import json
import re
import random
import sys
from urllib.parse import urlsplit

from pipecat.utils.security.redaction import redact_secrets

rng = random.Random(7)

HUGGING_FACE = re.compile(r"(hf_|api_org_)[A-Za-z]{34}")
NAMES = [
    "api_key", "apiKey", "Authorization", "X-Amz-Signature", "token", "accessToken", "url", "error", "n", "KeyError",
    "InvalidTokenError", "jwt.exceptions.ExpiredSignatureError", "AuthError", "max_tokens", "key-id", "ACCESS_KEY",
    "Cookie", "sig", "upload_id", "a.key", "clé", "secretary", "TokenWarning", "x.TokenError", "Error", "HTTPKey",
]
SEPS = ["=", ": ", ":", " := ", " => ", " = ", ":\n", "=="]
SCHEMES = ["", "", "", "Bearer ", "Basic ", "Token ", "Key  ", "AWS4-HMAC-SHA256 ", "Bearer"]
VALUES = [
    "abc123", "'def 456'", '"q"', "'cut", "[REDACTED]", "x[REDACTED]y", "[1, 2]", "", "https://u:p@h.example/x?token=t&n=1",
    "token: inner", "a,b", "é", "{'secret': 'x'}", "''", "redis://default:hunter2@redis:6379/0", "'two\nlines'",
]
TOKENS = [
    "sk-" + "a" * 20, "sk-" + "a" * 19, "xsk-" + "a" * 30, "AKIA" + "Z" * 16, "AKIA" + "Z" * 17, "A3TX" + "0" * 16,
    "ABSK" + "a" * 109 + "===", "bedrock-api-key-a=b", "AIza" + "_" * 40, "ghp_" + "a" * 36, "gho_" + "a" * 35,
    "github_pat_" + "é" * 82, "xoxb-" + "1" * 10, "xoxz-" + "1" * 10, "xapp-1-" + "a" * 12, "hf_" + "b" * 34,
    "api_org_" + "b" * 34, "pplx-" + "c" * 48, "SK" + "f" * 32, "SK" + "g" * 32, "eyJabcdefgh.abcdefgh.", "eyJabcdefgh.abcdefgh",
    "https://hooks.slack.com/services/" + "a/" * 12, "https://hooks.slack.com/workflows/" + "a" * 21,
    "https://hooks.slack.com/other/" + "a" * 21, "-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----",
    "-----BEGIN PRIVATE KEY BLOCK-----abc", "-----BEGIN PUBLIC KEY-----abc-----END PUBLIC KEY-----",
    "-----BEGIN PRIVATE KEY PRIVATE KEY-----x-----END PRIVATE KEY----- y",
]
GLUE = [" ", ", ", "", "&", "\n", "}", " (", ") ", "'", "é", "-", "_"]

texts = [t + end for t in TOKENS for end in ["", " after", "x"]]
for _ in range(900):
    text = ""
    for _ in range(rng.randint(1, 4)):
        kind = rng.random()
        if kind < 0.75:
            name = rng.choice(NAMES)
            if rng.random() < 0.3:
                quote = rng.choice("'\"")
                name = quote + name + (quote if rng.random() < 0.9 else "")
            text += name + rng.choice(SEPS) + rng.choice(SCHEMES) + rng.choice(VALUES)
        elif kind < 0.9:
            text += rng.choice(VALUES)
        else:
            text += rng.choice(TOKENS)[:60]
        text += rng.choice(GLUE)
    texts.append(text)

addresses = [
    "8.8.8.8", "0.0.0.0", "10.0.0.1", "11.0.0.1", "127.0.0.1", "169.254.169.254", "172.15.0.1", "172.16.0.1", "172.32.0.1",
    "192.0.0.1", "192.0.0.9", "192.0.0.10", "192.0.0.170", "192.0.1.1", "192.0.2.1", "192.88.99.1", "192.168.1.1", "198.17.0.1",
    "198.18.0.1", "198.20.0.1", "198.51.100.7", "203.0.113.1", "224.0.0.1", "239.0.0.1", "240.0.0.1", "255.255.255.255",
    "100.63.0.1", "100.64.0.1", "100.128.0.1", "::", "::1", "::2", "::ffff:10.0.0.1", "::ffff:8.8.8.8", "64:ff9b::1",
    "64:ff9b:1::1", "64:ff9b:2::1", "100::1", "100:0:0:1::1", "2001::1", "2001:1::1", "2001:1::2", "2001:1::3", "2001:3::1",
    "2001:4:112::1", "2001:20::1", "2001:30::1", "2001:40::1", "2001:200::1", "2001:db8::1", "2002::1", "2003::1", "fbff::1",
    "fc00::1", "fdff::1", "fe80::1", "fe80::1%eth0", "febf::1", "fec0::1", "ff02::1", "2606:4700:4700::1111",
    "1:2:3:4:5:6:7:8", "1:2:3:4:5:6:1.2.3.4", "1:2:3:4:5:6:7::", "::2:3:4:5:6:7:8",
    "", "1.2.3", "1.2.3.4.5", "01.2.3.4", "256.1.1.1", "1.2.3.x", "1:2:3", ":::", "1::2::3", "12345::", "g::", ":1:2:3:4:5:6:7",
    "1:2:3:4:5:6:7:8:9", "1:2:3:4:5:6:7:8::", "::1%", "::1%a%b", "1.2.3.4%a", "::1.2.3", "::1.2.3.4:5", "1.2.3.4::", "1:1.2.3.4::1",
]


def is_global(text):
    try:
        return ipaddress.ip_address(text).is_global
    except ValueError:
        return None


for _ in range(150):
    addresses.append(str(ipaddress.IPv4Address(rng.getrandbits(32))))
for _ in range(100):
    top = rng.choice([0x2001, 0x2002, 0xFC00, 0xFE80, 0x2606, 0x64, 0x100, 0])
    addresses.append(str(ipaddress.IPv6Address(top << 112 | (rng.getrandbits(112) >> rng.choice([0, 16, 80])))))

urls = [
    "https://example.com/doc.pdf", "http://User:pa@ss@Example.COM:8080/x@y", "http://[::1]:80/a", "//host/x", "not-a-url", "",
    "http://", "http:///x", "https://a.b?x=//c", "https://a.b#frag", "file:///etc/passwd", "http://127.0.0.1", "s3://bucket/key",
    "http://host:/", "http://@host/",
    "http://ho\tst\n/", " \x1f http://host/", "\u00a0http://host/", "ht\ttp://host/", "1a://host", "a_b://host/", "://host", ":x//host",
    "http://a[::1]/", "http://[::1]x/", "http://[::1", "http://::1]", "http://[]@host/", "http://u[::1]@[::2]:80/", "http://[1.2.3.4]/",
    "http://[v1.a]/", "http://[v1a]/", "http://[vg.a]/", "http://[v1.]/", "http://[FE80::1%Eth0]:80/", "http://HOST%Zone/", "http://a\uff0fb/",
    "http://a\uff20b/", "http://a\u2100b/", "http://u@A\\b/", "x http://host/",
]


def hostname(url):
    try:
        return urlsplit(url).hostname
    except ValueError:
        return None


networks = []
for network in ["10.0.0.0/8", "192.168.0.0/16", "10.0.0.5", "0.0.0.0/0", "fd00::/8", "2001:db8::/33", "::/0", "::1", "10.1.2.128/25"]:
    for address in ["10.0.0.5", "10.255.0.1", "11.0.0.1", "192.168.255.255", "10.1.2.200", "10.1.2.1", "fd12::1", "fe80::1", "2001:db8::1", "2001:db8:8000::1", "::1"]:
        networks.append([network, address, ipaddress.ip_address(address) in ipaddress.ip_network(network)])
networks += [["10.0.0.0/08", "10.1.2.3", True], ["10.0.0.0/008", "11.1.2.3", False]]
for network, address, holds in networks[-2:]:
    assert (ipaddress.ip_address(address) in ipaddress.ip_network(network)) == holds
for bad in ["10.0.0.5/8", "10.0.0.0/+8", "10.0.0.0/8/8", "10.0.0.0/00033", "10.0.0.0/33", "x", "::/129", "10.0.0.0/", "", "fd00::1/8", "10.0.0.0/-1"]:
    try:
        ipaddress.ip_network(bad)
        raise SystemExit(f"{bad} is fine")
    except ValueError:
        networks.append([bad, "10.0.0.1", None])

json.dump(
    {
        # Hugging Face tokens stay out of the file, where a secret scanner takes them for real ones: the Blood
        # test makes its own.
        "redaction": [[t, redact_secrets(t)] for t in dict.fromkeys(texts) if not HUGGING_FACE.search(t)],
        "addresses": [[a, is_global(a)] for a in addresses],
        "hosts": [[u, hostname(u)] for u in urls],
        "networks": networks,
    },
    open(sys.argv[1], "w"),
    ensure_ascii=False,
    separators=(",", ":"),
)
