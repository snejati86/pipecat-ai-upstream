# Status: context

Ported from upstream `7d96b51`: `llm_context.py`, `llm_context_realtime_patch.py`, `services/realtime_context_sync.py`, `async_tool_messages.py`,
`llm_context_summarization.py`, `llm_context_summarizer.py`, `adapters/llm/schemas`, `base_llm_adapter.py`,
`open_ai_adapter.py`, `utils/image.py`, and the caches of `utils/file_resolver.py`.
`tools/oracle/context.py` records upstream's results in `testdata/context/cases.json`, and
`tools/oracle/context_verify.py` a second, more awkward set in `verify.json`.

`RealtimeContextSync` keeps a realtime service's conversation in step. The service hands it frames with `on_frame`, the
function calls it pushes with `on_pushed`, and implements `SyncTarget`; `SyncOptions` says what the provider can do.
`tools/oracle/context_realtime_sync.py` and `realtime_context_sync.py` record it, the latter for `pipecat.openai_realtime`.

## Different by design

- `LLMSpecificMessage` is the JSON object `{"llm": .., "message": ..}`, since the kernel's messages are JSON values.
- A realtime patch names messages by value and occurrence, because values have no object identity. `from_diff`
  treats the new list as copies, as upstream's transforms produce; the list a patch yields is the same either way,
  though which of several equal messages it keeps can differ when upstream is given the same objects. Adding a
  message before, or removing, one of several equal messages between diffing and applying can shift which one a
  patch means. The tool message of a running call is still found once the call's result is written into it.
- The kernel's `LLMContext` has no place for applied patches: `PatchLog` holds them, and `PatchLog.metadata` tells a
  `RealtimeContextSync` of them, which gets copies of the context. Messages have no identity either, so of two that say
  the same it may take the other one.
- The summarizer returns a `SummarizerEvent` where upstream calls an event handler, takes request ids from `Ctx`
  instead of UUIDs, and names a dedicated LLM instead of holding it. It recognises its last summary message by
  value, not identity.
- Log lines are returned (`AdapterState.warnings`, `SummarizerEvent.Failed`, the count from `messages_for`).
- An empty list of audio frames gives `.None`; upstream raises `IndexError`.
- `summary_message_template` takes `{summary}`, `{{` and `}}`. Python's conversions and format specs
  (`{summary!r}`, `{summary:>9}`) are reported as `Failed`, as upstream's `format` errors are.
- Malformed parts that crash upstream (a content item without a `type`, a `text` that is not a string) are passed
  through or counted as nothing.
- `pending_files` lists every file at once, so of several bad items the error it reports can be a later one.
- Upstream's data-URL cache ignores the MIME type, so a URL used with two types is sent twice under the first. Here
  each item keeps its own.
- `python_str` writes code points unassigned in Unicode as they are; Python escapes them. JSON text holding a lone
  surrogate reads as U+FFFD, and `NaN` or `Infinity`, which Python accepts, is not JSON here.
- `values_equal` takes an integer beyond 64 bits as equal to any float it rounds to.

## Not ported

| Upstream | Reason |
|---|---|
| `DirectFunctionWrapper` signature and docstring reading, enum argument conversion | Blood cannot inspect a function at run time. `ParamType` and `tool_from_params` give the same schemas |
| `FunctionSchema.handler`, `tool_options` | Hold callables; registering handlers is the LLM service's area |
| `FileResolver` downloads, storage backends and host classification | In `pipecat.extensions`: `pending_files` names what a service must fetch |
| `LLMContextSummarizationConfig` | Deprecated alias of `LLMAutoContextSummarizationConfig` |
| `pipecat.adapters.*` import shims, sync `get_llm_invocation_params` warning | Python packaging only |
| Provider-native tool lists passed instead of a `ToolsSchema` | The kernel's context holds only `ToolSchema`s; use `CustomTools` |
| Raw images in Pillow modes other than `L`, `RGB`, `RGBA`, `RGBX` and `CMYK` | Refused with `ImageError`; each needs its own Pillow colour conversion |
| Byte-identical JPEGs | Same quality and subsampling as Pillow, from a different encoder |
