# Status: aws

Ported from upstream: `services/aws/{utils,tts,stt,llm,agent_core}.py`, `services/aws/nova_sonic/{llm,session_continuation}.py`,
`services/aws/sagemaker/bidi_client.py`, `services/deepgram/sagemaker/{stt,tts}.py`,
`services/deepgram/flux/sagemaker/{stt,tts}.py` (with `flux/tts_base.py`), `services/nvidia/sagemaker/{stt,tts}.py`,
and `adapters/llm/services/{bedrock_adapter,aws_nova_sonic_adapter}.py`.

## Using it

- `AwsCredentials` holds keys and region. `resolve_credentials` fills in what the environment variables give.
- Services: `polly_tts`, `transcribe_stt`, `BedrockDialect` with `bedrock_settings` (for `pipecat.llm`'s service),
  `agent_core`, `NovaSonic.new`.
- On a SageMaker endpoint: `deepgram_sagemaker_stt`, `deepgram_flux_sagemaker_stt`, `nvidia_sagemaker_stt`,
  `deepgram_sagemaker_tts`, `deepgram_flux_sagemaker_tts`, `nvidia_sagemaker_tts`, `nvidia_sagemaker_http_tts`.
- Building blocks: `Signer` (Signature Version 4 in headers or in an address), `EventMessage`, `EventDecoder` and
  `EventSigner` (event streams), `DuplexStream` (a request and an answer that are both event streams, over HTTP/2).
  `SageMaker.new(service, options)` runs any service written for a WebSocket on an endpoint: the service connects to
  `sagemaker_url(path, query)`.

`DuplexStream` needs a driver that opens `h2://` addresses. `pipecat.live` does (`pipecat/live/duplex.blood`).

## How it is checked

`tools/oracle/aws_*.py` run upstream with its AWS packages, on a virtual clock and without a network, and record what it
sends and pushes in `testdata/aws`. The keys are the example keys of AWS's documentation. Nova Sonic was also compared on
500 random conversations, half of them with session continuation. A second review ran 40 more of those, and random cases
that it wrote anew: 300 streamed answers of Bedrock's, 282 contexts for it, 200 addresses and 60 sessions of Transcribe's,
and 90 scripts of speech on SageMaker. All agreed but for what is listed below.
**Nothing has been tried against AWS itself.** The HTTP/2 driver was tested against a server in the same process.

## Not ported

- AWS's default credential chain beyond environment variables: profiles, SSO, container and instance roles. Without keys
  a service reports it and connects nowhere.
- The correction of the conversation after an interruption of Flux speech: upstream pushes an `LLMMessagesTransformFrame`
  that replaces the assistant's last message with what Flux says was heard. `pipecat.MessageTransform` is a closed set
  without such a member. `PipelineFlushFrame`s are not held back for it either.
- `format_deepgram_pronunciation` is ported here. Deepgram's own WebSocket and HTTP speech services, which have it
  upstream, are not part of this area.
- The connection events (`on_connected`, `on_disconnected`, `on_connection_error`) and tracing spans.
- Checks of parameters on the client. AWS refuses a wrong request, in its own words.

## Different by design

Plain requests (Polly, Bedrock, AgentCore, SageMaker's HTTP speech):

- The wait before another try is half of the range from which `botocore` draws, so that a pipeline replays the same way.
- Regions of AWS's other partitions (China, the European sovereign cloud and the isolated ones) have the addresses that
  `botocore` gives them. Transcribe, Nova Sonic and the streams to SageMaker always go to `amazonaws.com`, as upstream's.
- SageMaker's HTTP speech uses the session token when there is one. Upstream passes the two keys alone.
- Bedrock: a `contentBlockStart` with an empty `start`, which AWS does not send, is passed over. In `botocore` it ends the
  reply with an error.
- Bedrock: the `type` member that a schema of Bedrock's does not know is taken out of content parts.
- AgentCore: session ids are made from the clock and the frame ids unless `id_seed` is given. An answer that is no event
  stream is read whole.
- SageMaker's HTTP speech passes on audio in whole samples. A text without letters or digits is dropped before a speech
  context starts. Upstream starts one, and three without audio make a service unusable.

Transcribe: the headers that every WebSocket handshake has anyway are not sent twice. A null language without
identification options leaves out `language-code`.

Nova Sonic:

- When the assistant stays silent and a session is replaced for that, upstream builds the new session, tells it
  everything, and then loses it. Here it becomes the current one.
- A session that ends while its successor is being prepared: the prepared one is closed at once, not a second later.
- A next session that fails is dropped with a warning. The conversation goes on in the old one.
- The end of the pipeline does not wait a second for Nova's last events.
- A session that is opened again tells the next one a history that starts anew. Upstream adds the conversation to what it
  has already, so that Nova hears it twice.
- Settings that are `None` are left out of the events.

SageMaker:

- `DuplexStream` words errors as AWS's SDK does. The text for errors without a class of their own within a stream is
  written from the SDK's source and was not seen in practice.
- A session ends with the message that closes its input. The service hears nothing after that.
- A session that finds no network is tried again, like one that is throttled. Upstream tries again after Python's own
  connection errors but not after those of AWS's HTTP library, and does not say either that such an error is one of the
  connection.
- NVIDIA's speech closes a session that it gives up after three quick failures. Upstream leaves it open to the end.
- A Deepgram or NVIDIA recognition session that broke stays down, as upstream. Speech connects again with the next text;
  upstream's Aura service goes on writing to the dead stream.
- NVIDIA's recognition reports an ended stream once. Upstream asks the ended stream again without a pause.
- Flux recognition closes a session that Flux did not confirm along with the error. Upstream leaves it open to the end.
- NVIDIA's speech sends `input_text.done` at an interruption and replaces the session at once. Upstream waits up to five
  seconds for an answer, and the interruption with it. Audio still held when the container says that the speech is
  complete is played, where upstream keeps it for the next text.
- A session that neither starts nor fails is given up after 120 s, or after `connection_timeout` for Flux recognition.

## Changes elsewhere

- `pipecat.live`: `h2://` streams.
- `pipecat.llm`: `ClientPolicy.signer` signs each try, `silent_head_stalls`, `Calls.can_run`, `Dialect.keeps_calls`.
- `pipecat.stt`: `SttDialect.{connect_at, starts_connected, connect_is_final}`, `SttStream.with_dialect`,
  `WsLinkOptions.{forbidden_can_pass, coded_losses, holds_back}`.
- `pipecat.tts`: `TtsHttpDialect.policy`, `TtsWsDialect.{connect_category, connect_is_final, after_interruption,
  on_replacing}`, `TtsCore.playback`.
- Fixed: metrics of a speech or recognition service without a model carry "" as the model, as upstream's do.
