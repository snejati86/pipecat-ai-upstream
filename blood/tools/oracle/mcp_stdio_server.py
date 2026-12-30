"""An MCP server on stdin and stdout that answers from a script, for extensions_mcp.py and pipecat/extensions/mcp_tests.blood.

    python mcp_stdio_server.py REPLIES LOG

REPLIES is a JSON object as in extensions_mcp.py. LOG gets every message, and what it holds from an earlier process counts.
"""

import json
import sys

replies = json.loads(sys.argv[1])
with open(sys.argv[2], "a+") as log:
    log.seek(0)
    seen = [json.loads(line).get("method", "answer") for line in log]
    for line in sys.stdin:
        log.write(line)
        log.flush()
        message = json.loads(line)
        key = message.get("method", "answer")
        entries = replies[key]
        status, _, body = entries[min(seen.count(key), len(entries) - 1)]
        seen.append(key)
        if status == 0:
            sys.exit(1)
        if body:
            sys.stdout.write(body.replace("$ID", json.dumps(message.get("id"))) + "\n")
            sys.stdout.flush()
