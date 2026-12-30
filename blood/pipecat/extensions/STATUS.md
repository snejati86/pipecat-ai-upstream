# Status: extensions

Ported from upstream: `services/base_llm_extension.py`, the hook-up of turn completion and wait reassurance to an LLM service,
`extensions/ivr/ivr_navigator.py`, `extensions/voicemail/voicemail_detector.py`, `classifiers/` (for text),
`services/mcp_service.py` with the client of the MCP SDK 2.4.1 over streamable HTTP and SSE, `services/mem0/memory.py` with
the cloud requests of mem0ai 2.2.1, the Keenable web search, `services/image_service.py`, `services/openai/image.py`,
`services/fal/image.py`, `services/vision_service.py`, `services/realtime_context_sync.py`, and the pure parts of
`utils/{file_resolver,file_storage,security}`. The async tool extension is part of `pipecat.llm`.

Tests replay recordings of upstream in `testdata/extensions`, made by `tools/oracle/extensions_*.py`. `extensions_mcp.py` and
`extensions_media.py` need the `mcp` and `mem0ai` packages, unpacked in a directory. The realtime sync was also run once
against 3,500 random scenarios; 50 are kept. Redaction, hosts, addresses, networks, classifier replies, IVR scripts and endpoint
URLs were run once against several thousand more random cases of upstream.

## Using it

- `ExtendedLLM` is an `LLMService` with an extension; a pair of extensions is one too. `standard.blood` has turn completion and wait
  reassurance, `MCPTools` offers an MCP server's tools, and `keenable_web_search` makes the client for Keenable's.
- `ivr_navigator(llm, handler, goal)` and `voicemail_pipeline(detector, between)` are pipeline stages.
- `ImageGenService.new(OpenAIImages { .. })` or `FalImages`; another API implements `ImageGenerator`, and a vision API `VisionModel`.
- `RealtimeContextSync` belongs to a realtime service, which implements `RealtimeProvider`, hands it every frame, and passes on the frame it
  returns. A frame's `realtime_patch` is read with `pipecat.context.RealtimePatch.from_json`; whoever keeps the context applies it.
- What upstream logs, `take_warnings` returns.

## Different by design

- An MCP server's tools are offered from the first inference after the server listed them. Upstream waits for the list.
- A cancelled call of an extension from within its own output is ignored without a log line.
- A frame that a second, later copy of an extension would swallow is still forwarded.
- An event of an MCP server's stream may be larger than the 1 MiB the SDK allows; a message ends at 16 MiB.
- Mem0's API key is not checked with a ping, and its telemetry and client identification headers are not sent.
- What Mem0 remembered stays in the conversation as upstream has it, but the memory processor keeps it: a context's owner does not
  see the messages it adds. It drops them when a context gets shorter or no longer has the message they stood behind.
- The LLM classifier does not read `NaN` and `Infinity` in a reply's JSON, numbers too large for a float, or numbers in text with
  underscores or other than ASCII digits.
- An image that cannot be read is reported as "cannot identify image file", without Python's object name. A palette image from Fal comes as RGB;
  upstream passes on the palette's indexes. JPEGs are decoded by Blood's `image` package, so pixels can differ slightly from Pillow's.
- `RealtimeContextSync` sees the context only in frames, as values. It works out from each context frame which patches the context has
  applied, takes a message it is told of as written after all patches so far, and does not see what the context gains in between.
  Equal messages count as the same one: which of two is kept can differ from upstream, not what the list says.
  Warnings name the frame's class without its number.
- A provider's items are returned by the call that makes them rather than recorded from within an event handler.
- Hosts are checked against the addresses the caller has looked up, as there is no DNS command. Networks with a netmask instead of a prefix
  length are refused. Shared address space (100.64.0.0/10) is not global when mapped into IPv6 either; Python says it is.
- The file resolver's HTTP errors have the status without the reason phrase. Text about malformed JSON is worded differently.

## Not ported

| Upstream | Reason |
|---|---|
| MCP over stdio | Pipeline I/O has no command for a child process |
| MCP's standalone GET stream for messages the server starts, and checks of structured output against its schema | Upstream's service uses neither. The SDK's extra tool listing after a reconnect belongs to the check |
| The MCP client's connect timeout | The I/O runner's to apply |
| MCP's deprecated `register_tools` and `get_tools_schema` | |
| `services/moondream` | Runs a local model with PyTorch; it has no HTTP API upstream |
| Mem0's `local_config` | Runs Mem0 itself, with a vector store and its own LLM |
| Classifier states and instructions other than text, with images, audio and files | The voicemail detector needs text only |
| `utils/http.py` | Works around Python packaging |
| `utils/network.py` | Ported in `pipecat.stt`, whose connections use it |
| Expressive conversation | A separate feature of the TTS services |
| Deprecated arguments (`filter_incomplete_user_turns`, the detector's `llm` and `custom_system_prompt`, `InputParams`, direct model arguments) | |
