"""Audit the private SIP library against the original rsipstack 0.8.12 archive.

Run with the path to the rsipstack-0.8.12.crate file from the Cargo cache.
"""

import hashlib
import pathlib
import re
import sys
import tarfile
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]
VENDOR = ROOT / "vendor" / "rsipstack"
ARCHIVE_SHA256 = "00eb2beb0effd3cccf92e5c81828fd98318bfca82c1e9cf2adb00148c940b851"
DETACHED_TEST_MODULES = {
    pathlib.PurePosixPath(f"src/{name}/mod.rs")
    for name in ("dialog", "transaction", "transport")
}


# After dropping detached test-module declarations, rustfmt removes the
# adjacent empty lines. Four upstream example lines have trailing spaces.
SOURCE_FORMATTING = {
    "src/dialog/mod.rs": ('pub mod subscription;\n\n\n/// SIP Dialog Identifier', 'pub mod subscription;\n\n/// SIP Dialog Identifier', 1),
    "src/transport/mod.rs": ('pub use websocket::WebSocketListenerConnection;\n\n', 'pub use websocket::WebSocketListenerConnection;\n', 1),
    "src/transaction/endpoint.rs": ('///     \n', '///\n', 4),
}

def check_runtime_sources(archive):
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == ARCHIVE_SHA256
    expected = set()
    with tarfile.open(archive, "r:gz") as files:
        for entry in files:
            path = pathlib.PurePosixPath(entry.name).relative_to("rsipstack-0.8.12")
            if path.suffix != ".rs" or path.parts[0] != "src":
                continue
            if {"bin", "test", "tests"}.intersection(path.parts[:-1]):
                continue
            source = files.extractfile(entry).read().decode()
            if path in DETACHED_TEST_MODULES:
                source = re.sub(
                    r'#\[cfg\((?:test|all\(test, feature = "platform-tokio"\))\)\]\n'
                    r"(?:pub )?mod tests;\n",
                    "",
                    source,
                )
            if str(path) in SOURCE_FORMATTING:
                before, after, count = SOURCE_FORMATTING[str(path)]
                assert source.count(before) == count
                source = source.replace(before, after)
            assert (VENDOR / path).read_bytes() == source.encode(), path
            expected.add(path)
        license_text = files.extractfile("rsipstack-0.8.12/LICENSE").read()
        assert (VENDOR / "LICENSE").read_bytes() == license_text
    actual = {p.relative_to(VENDOR) for p in (VENDOR / "src").rglob("*.rs")}
    assert expected == actual
    return len(expected)


def check_diagnostic_routing():
    config = tomllib.loads((VENDOR / "Cargo.toml").read_text())
    root = tomllib.loads((ROOT / "Cargo.toml").read_text())
    library = root["dependencies"]["rsipstack"]
    assert library["package"] == config["package"]["name"] == "pipecat-rsipstack"
    assert library["path"] == "vendor/rsipstack"
    assert library["version"] == "=" + config["package"]["version"]
    assert config["package"]["publish"] is False

    adapter = config["dependencies"]["tracing"]
    facade = tomllib.loads((VENDOR / "diagnostics" / "Cargo.toml").read_text())
    assert adapter["package"] == facade["package"]["name"] == "pipecat-sip-diagnostics"
    assert adapter["path"] == "diagnostics"
    assert adapter["version"] == "=" + facade["package"]["version"]
    assert facade["package"]["publish"] is False

    assert library["default-features"] is False
    assert "redacted-diagnostics" not in library["features"]
    assert "rsipstack/redacted-diagnostics" not in root["features"]["sip"]
    assert "rsipstack/redacted-diagnostics" in root["features"]["sip-tls"]
    assert "sip-tls" in root["features"]["sip-srtp"]
    assert config["features"]["redacted-diagnostics"] == ["tracing/redacted"]
    assert "redacted-diagnostics" not in config["features"]["default"]
    assert not adapter.get("features")
    assert facade["features"] == {"default": [], "redacted": []}
    assert facade["dependencies"]["tracing-backend"]["package"] == "tracing"

    directory = VENDOR / "diagnostics"
    source = (directory / "src/lib.rs").read_text()
    redacted = r'#\[cfg\(feature = "redacted"\)\]\s+'
    macros = re.findall(redacted + r"#\[macro_export\]\s+macro_rules! (\w+)", source)
    assert set(macros) == {"trace", "debug", "info", "warn"}
    assert len(macros) == source.count("#[macro_export]") == 4
    ordinary = '#[cfg(not(feature = "redacted"))]'
    assert ordinary + "\npub use tracing_backend::{debug, info, trace, warn};" in source
    assert '#![cfg(feature = "redacted")]' in (directory / "tests/no_dynamic_arguments.rs").read_text()
    assert '#![cfg(not(feature = "redacted"))]' in (directory / "tests/formatted_arguments.rs").read_text()


if __name__ == "__main__":
    count = check_runtime_sources(pathlib.Path(sys.argv[1]))
    check_diagnostic_routing()
    print(f"Verified {count} original library sources, license, and private diagnostic routing")
