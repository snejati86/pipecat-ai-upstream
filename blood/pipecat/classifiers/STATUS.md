# Status of the classifiers area

Ports `pipecat/classifiers/` from upstream: the base classifier, the LLM classifier, the clients of OpenAI Decisions,
Zoom Decisions, NVIDIA Nemotron Decision, Google Decisions, Hume's audio decisions, Cloudflare Clef and Typesafe Jev,
and what surrounds the models of the voice and tone classifiers.

## Using it

- A provider is a config struct: `OpenAIDecisions { api_key: key }.classifier()?` gives a `Classifier`. An LLM service
  becomes one with `LLMBackend.new(service).classifier()`.
- A processor drives it: `setup` early, `ask(state, questions, inputs, ctx)` for an id, and every I/O event and timer
  passed on. A `ClassifierReply` carries the id, the answers or an error, and the metrics to push.
- `Answers.yes_no`, `choice` and `score` read an answer by name and fail for another kind, as upstream's typed methods do.
- `ClassifierTurns.new(classifier)` is the `TurnClassifier` of a `pipecat.turns.UserTurnProcessor`, for the questions of
  `ClassifierStop`. Keep its `messages` up to date with the conversation.
- Another provider implements `Provider`, and anything else that answers questions `Backend` or `LocalModel`.
- `ZoomDecisions.ids` and `Jev.ids` make the ids sent with requests. Seed them from the system for ids that are unique.

## Not ported

- The models of the voice and tone classifiers: Whisper's log-mel features, the tokenizer, the ONNX sessions and the
  downloads from Hugging Face. There is no ONNX runtime for this language. `VoiceReader` and `ToneReader` do the rest
  around a `VoiceNetwork` and a `ToneNetwork` that the application supplies. The number of threads, the choice between
  variants, loading from a folder and sharing a loaded model go with them.
- Shared clients (`client=`), and closing only a client of one's own. A classifier owns its connection state; the driver
  owns the connections. Keep-alive, HTTP/2 and the pool limits are the driver's.
- API keys from environment variables. The application passes them.
- The deprecated `images=` argument, the deprecated `services/zoom_ai/decisions.py` and the `classifiers/jev` alias.
- Debug logs. Warnings come from `take_warnings`.
- The voicemail detector and the other processors that use classifiers belong to other areas.

## Different from upstream

- `flow_control` needs no code of its own for classifiers, here or upstream. Tests run one in a branch of a parallel
  pipeline.
- A local model runs inside `ask` and holds up its processor. Upstream runs it in a thread.
- The transport tells three kinds of failure apart, so errors say `ReadTimeout('')`, `ConnectError(..)` or
  `ReadError(..)` where upstream's can name any httpx exception.
- The words after "not valid JSON" are this parser's, not Python's. `NaN` and `Infinity` in a reply are not valid JSON.
- Where upstream lets an `AttributeError`, `TypeError`, `ValueError` or a validation error out for a malformed reply,
  the reply is a `ClassifierError`.
- Token counts can't be negative. A provider's negative count is 0, and one past 64 bits is the largest there is.
- JSON nested more than 128 deep is not valid here. Python reads about 1,000 levels. Bodies must be UTF-8, where
  Python's `json.loads` also recognizes UTF-16 and UTF-32.
- When Google's connecting request fails with a body that isn't UTF-8, upstream gives up at once with a
  `UnicodeDecodeError`. Here it is tried again as usual.
- A Google `Retry-After` of infinity ends the request with upstream's `OverflowError`. A finite wait that is too long
  ends at the timeout.
- The live driver follows redirects, and drops only `Authorization` and cookies for another host, not `x-api-key` or
  `x-goog-api-key`. Upstream's httpx clients don't follow them.
- Numbers in text are read in ASCII digits only. Python's `float` takes the digits of any script.
- google-genai varies its waits at random, which would make a pipeline unrepeatable. Here they are the full backoff.
- `User-Agent` and `x-goog-api-client` name this package, without Python's or httpx's version.
- `ClassifierImage.new` reads the type from the first bytes only. Upstream has Pillow open the image.
- A score question with fewer than two levels is refused by `ask`. Upstream refuses to construct it.
- A turn's classifier that fails gives two warnings: the strategy's and one with the reason.

## Checked against upstream

`tools/oracle/classifiers.py` runs upstream's classifiers against a scripted transport and records them in
`testdata/classifiers/`. The tests replay about 2,200 cases.

- `requests.json`: method, URL, headers and the exact body for every kind of question, state and input.
- `inputs.json`: which images, clips and files each classifier refuses.
- `replies.json`: odd answers, probabilities, usage and bodies.
- `failures.json`: error statuses, `Retry-After` in many forms, lost connections, the number of tries and each wait.
- `connects.json`: the request that opens the connection.
- `fuzz.json` and `llm_fuzz.json`: replies and errors with damaged values, bytes and headers, from
  `tools/oracle/classifiers_fuzz.py`. It takes a number of cases and a seed; about 5,600 cases for each of three seeds
  were compared, and a small set is kept.
- `llm.json`: prompts, schemas and replies. `voice.json` and `tone.json`: readings around a network of fixed values.

Google's `Retry-After` beyond its timeout isn't recorded, because the script's clock doesn't run google-genai's timeout.
No test has spoken to a provider's API.
