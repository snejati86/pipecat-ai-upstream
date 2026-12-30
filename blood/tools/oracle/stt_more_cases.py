"""The scripts tools/oracle/stt_more.py plays through upstream's services.

A case names a service, its constructor `options`, its `settings` and its `steps`. `greetings` has
what the server does with each connection, the last standing for all after it: a list of messages to
send, or an HTTP status to refuse the handshake with. They go out at once, or with `asks` after the
service's first message. `bye` answers a message that contains
`on`, and can close the connection then. `rate` is the pipeline's input rate.

Steps are `[kind, ...]`: `message` (from the server), `close` (code, reason), `audio` (samples at
16 kHz), `start` and `stop` (the pipeline's VAD), `user_started` and `user_stopped` (the user's turn), `settings`, `wait` (milliseconds), `speak`
(samples and the responses the HTTP server gives, for services with a request per utterance), `end`.
"""


def m(**message):
    return ["message", message]


def vad(inactive: float, *others):
    predictions = [{"horizon_s": 1.0, "inactivity_prob": 0.99}, {"horizon_s": 3.0, "inactivity_prob": inactive}]
    return m(type="step", vad=predictions + list(others))


GRADIUM = [
    {
        "steps": [
            ["audio", 640],
            ["audio", 2000],
            m(type="text", text="Hello"),
            m(type="text", text="there."),
            ["stop"],
            m(type="flushed", flush_id="7"),
            ["wait", 150],
            m(type="text", text="And"),
            ["stop"],
            m(type="flushed", flush_id=2),
            ["wait", 150],
            m(type="flushed", flush_id="2"),
            ["wait", 150],
            vad(0.1),
            m(type="error", message="it's \"bad\"", code=1003, more=[None, True, 1.5]),
            m(type="end_of_stream"),
            ["settings", {"eot_threshold": 0.9}],
            ["settings", {"language": "fr", "delay_in_frames": 8}],
            ["audio", 1280],
            ["end"],
        ]
    },
    {
        "options": {"enable_turn_detection": True},
        "settings": {"language": "en-US", "post_flush_cooldown_frames": 2},
        "steps": [
            vad(0.1),
            vad(0.9),
            vad(0.4),
            vad(0.3),
            m(type="text", text="One"),
            m(type="text", text="two"),
            ["stop"],
            vad(0.5),
            vad(0.1),
            m(type="flushed", flush_id="1"),
            ["wait", 150],
            vad(0.1),
            vad(0.1),
            vad(0.1),
            m(type="text", text="Three"),
            ["close", 1011, "bye"],
            ["wait", 100],
            m(type="text", text="four"),
            vad(0.9),
            m(type="text", text="five"),
            ["close", 1011, "bye"],
            ["wait", 100],
            vad(0.9),
            vad(0.1),
            m(type="step", vad=[]),
            ["settings", {"eot_horizon_s": 1.0}],
            vad(0.1),
        ],
    },
    {
        "options": {"encoding": "ulaw_8000", "log_level": "warning"},
        "settings": {"language": "pt-BR", "delay_in_frames": None, "model": "m"},
        "greetings": [[{"type": "log", "message": "hi"}, {"type": "ready"}]],
        "rate": 8000,
        "steps": [["audio", 4000]],
    },
    {
        "settings": {"language": None, "delay_in_frames": None},
        "rate": 44100,
        "steps": [["audio", 4000], ["stop"]],
    },
    {"greetings": [[{"type": "error", "message": "bad key"}], [{"type": "ready"}]], "steps": [["wait", 900], ["audio", 1280]]},
    {"greetings": [[{"type": "what"}], [{"type": "ready"}]], "steps": []},
    {"greetings": [401], "steps": [["audio", 1280]]},
]
for case in GRADIUM:
    case.setdefault("greetings", [[{"type": "ready"}]])
    case["asks"] = True

SMALLEST_WORDS = [
    {"word": "Hi", "speaker": 0},
    {"word": "there.", "speaker": 0},
    {"word": "Yes?", "speaker": 1},
]
SMALLEST = [
    {
        "steps": [
            ["audio", 160],
            m(transcript=" hel ", is_final=False, language="en"),
            m(transcript="hello ", is_final=True, language="en"),
            m(transcript="hallo", is_final=True),
            m(transcript="   ", is_final=True),
            m(status="ok"),
            ["stop"],
            m(transcript="Done.", is_final=True, is_last=True, language="hi"),
            ["settings", {"speaker_format": "{speaker}: {text}"}],
            ["settings", {"model": "pulse-2", "language": "hi"}],
            ["settings", {"model": "pulse-2"}],
            ["settings", {"language": "ta"}],
            ["end"],
        ]
    },
    {
        "options": {"base_url": "wss://eu.smallest.test/"},
        "settings": {
            "language": "pt-BR",
            "diarize": True,
            "speaker_format": "[{speaker_number}] {text}",
            "keywords": "Pip cat:2,Daily",
            "numerals": "true",
            "endpointing": False,
            "eou_timeout_ms": 800,
            "external_session_id": "a/b",
            "redact_pii": True,
        },
        "steps": [
            m(transcript="Hi there. Yes?", is_final=True, words=SMALLEST_WORDS, language="en"),
            m(transcript="Hi there.", is_final=False, words=SMALLEST_WORDS[:2], language="en"),
            m(transcript="No words.", is_final=True, language="en"),
        ],
    },
    {"settings": {"language": None, "word_timestamps": True}, "steps": []},
    {"greetings": [500, []], "steps": [["wait", 900]]},
]

XAI = [
    {
        "greetings": [[]],
        "steps": [
            ["audio", 160],
            m(type="transcript.created"),
            ["audio", 160],
            m(type="transcript.partial", text="hel", is_final=False),
            m(type="transcript.partial", text="hello", is_final=True, speech_final=False),
            m(type="transcript.partial", text="Hello.", is_final=True, speech_final=True),
            m(type="transcript.partial", text="", is_final=True, speech_final=True),
            m(type="transcript.partial", text=""),
            m(type="transcript.done", text=""),
            m(type="transcript.done", text="Left over."),
            m(type="error", message="slow down"),
            m(type="error", code=7),
            ["settings", {"speaker_format": "{text}"}],
            ["settings", {"language": "en-GB", "keyterm": ["Pipecat", "a b&c"]}],
            ["audio", 160],
            ["end"],
        ],
    },
    {
        "settings": {
            "language": "pt-BR",
            "interim_results": False,
            "endpointing": 300,
            "multichannel": False,
            "channels": 1,
            "diarize": True,
            "keyterm": "one",
            "filler_words": True,
            "format": True,
            "vad_threshold": 0.4,
            "smart_turn": 0.7,
            "smart_turn_timeout": 1500,
            "speaker_format": "{speaker}: {text}",
        },
        "steps": [
            m(
                type="transcript.partial",
                text="Hi there. Yes?",
                is_final=True,
                speech_final=True,
                words=[
                    {"text": "Hi", "speaker": 0},
                    {"word": "there.", "speaker": 0},
                    {"text": "Yes?", "speaker": 1},
                ],
            )
        ],
    },
    {
        "settings": {"language": "xx", "model": None},
        "steps": [m(type="transcript.partial", text="Hm", is_final=False)],
    },
    {"greetings": [429, []], "steps": [["wait", 900]]},
]

TRANSCRIPTION = "conversation.item.input_audio_transcription"
TOGETHER = [
    {
        "steps": [
            m(type="session.created"),
            ["audio", 320],
            m(type=f"{TRANSCRIPTION}.delta", transcript=" hel"),
            m(type=f"{TRANSCRIPTION}.delta", transcript="  "),
            m(type=f"{TRANSCRIPTION}.delta", delta="nope"),
            ["stop"],
            m(type=f"{TRANSCRIPTION}.completed", transcript=" Hello. "),
            m(type=f"{TRANSCRIPTION}.completed", transcript=" "),
            m(type=f"{TRANSCRIPTION}.failed", error={"code": "x", "message": "no"}),
            m(type=f"{TRANSCRIPTION}.failed"),
            ["settings", {"model": "openai/whisper-small"}],
            m(type="error", error={"code": "bad", "message": "broken"}),
            ["wait", 100],
            m(type="error", error={}),
            ["wait", 100],
        ]
    },
    {"rate": 8000, "options": {"base_url": "wss://t.test/v1"}, "steps": [["audio", 640], ["end"]]},
    {"greetings": [404], "steps": []},
]

CREATED = [{"type": "session.created"}]
OPENAI_REALTIME = [
    {
        "greetings": [CREATED],
        "steps": [
            ["settings", {"language": "fr"}],
            m(type="session.updated"),
            ["audio", 320],
            ["audio", 320],
            m(type=f"{TRANSCRIPTION}.delta", delta="hel"),
            m(type=f"{TRANSCRIPTION}.delta", delta=""),
            ["stop"],
            m(type="input_audio_buffer.committed"),
            m(type=f"{TRANSCRIPTION}.completed", transcript="Hello. "),
            m(type=f"{TRANSCRIPTION}.completed", transcript=""),
            m(type=f"{TRANSCRIPTION}.failed", error={"message": "no speech"}),
            m(type=f"{TRANSCRIPTION}.failed"),
            ["settings", {"prompt": "names", "language": "de-CH"}],
            ["settings", {"model": "gpt-4o-transcribe", "prompt": "names", "noise_reduction": "near_field"}],
            m(type="error", error={"code": "bad", "message": "broken"}),
            ["wait", 100],
            ["end"],
        ],
    },
    {
        "greetings": [CREATED],
        "options": {"turn_detection": {"type": "server_vad", "threshold": 0.6}, "should_interrupt": False},
        "settings": {"model": "gpt-4o-mini-transcribe", "prompt": "hi", "delay": "low", "noise_reduction": "far_field"},
        "steps": [
            m(type="input_audio_buffer.speech_started"),
            ["stop"],
            m(type="input_audio_buffer.speech_stopped"),
        ],
    },
    {
        "greetings": [CREATED],
        "options": {"turn_detection": "default", "base_url": "wss://o.test/realtime"},
        "settings": {"language": None, "prompt": "dropped"},
        "steps": [["stop"]],
    },
    {"greetings": [401], "steps": []},
]

READY = [{"sessionId": "s1"}]
META = [
    {
        "greetings": [READY],
        "steps": [
            ["audio", 160],
            m(type="speechStart", turnId=1),
            m(type="transcript", transcript="hel", final=False, turnId=1),
            m(type="transcript", transcript="hello", final=True, turnId=1),
            m(type="speechEnd", turnId=1),
            m(type="speechComplete", transcript=" Hello. ", turnId=1),
            m(type="speechComplete", transcript="  ", turnId=2),
            m(type="error", message="odd"),
            m(type="error", code=4),
            ["user_started"],
            ["settings", {"language": "es"}],
            ["stop"],
            ["user_stopped"],
            ["settings", {"speaker_format": "{speaker}> {text}"}],
            m(type="speechStart", turnId=3),
            m(type="speaker", label="A"),
            m(type="speechStart", turnId=4),
            m(type="speaker", label="B"),
            m(type="speechComplete", transcript="Uno.", turnId=3),
            m(type="speechComplete", transcript="Dos."),
            m(type="speechStart", turnId=5),
            m(type="speaker", label="A"),
            m(type="speaker", label="B"),
            m(type="speaker", label="A"),
            m(type="speechComplete", transcript="Tres.", turnId=5),
            m(type="speechStart", turnId=6),
            m(type="speaker", label="B"),
            m(type="speaker"),
            m(type="speechComplete", transcript="Cuatro.", turnId=6),
            ["end"],
        ],
    },
    {
        "greetings": [READY],
        "rate": 24000,
        "settings": {
            "mode": "PUSH_TO_TALK",
            "language_bias": ["en", "pt-BR"],
            "keywords": ["Pipecat"],
            "zdr_override": False,
            "emit_audio_progress": True,
        },
        "steps": [
            m(type="transcript", transcript="so", final=False),
            m(type="transcript", transcript="So. ", final=True),
        ],
    },
    {
        "greetings": [READY],
        "rate": 8000,
        "settings": {"language_bias": ["fr"], "language": None},
        "steps": [["audio", 320], m(type="speechComplete", transcript="Oui.", turnId=1)],
    },
    {"greetings": [READY], "settings": {"language": None}, "steps": [m(type="transcript", transcript="x")]},
    {"greetings": [[{"type": "error", "message": "bad token"}]], "steps": [["audio", 160], ["wait", 300]]},
    {"greetings": [[{"code": 3}]], "steps": []},
]
for case in META:
    case["asks"] = True


def plivo(transcript: str, final=True, finalize=False, languages=None):
    best = {"transcript": transcript}
    if languages is not None:
        best["languages"] = languages
    return m(type="Results", is_final=final, from_finalize=finalize, channel={"alternatives": [best]})


FIVE = ["en", "hi", "ta", "te", "bn"]
PLIVO = [
    {
        "bye": {"on": "CloseStream", "messages": [plivo("Last words.")[1]], "close": True},
        "steps": [
            ["audio", 160],
            plivo("hel", final=False),
            plivo("hello"),
            plivo(", . Hello there."),
            plivo(",.5"),
            plivo("..."),
            plivo("\u0964 \u0928\u092e\u0938\u094d\u0924\u0947"),
            ["stop"],
            plivo("Bye.", finalize=True),
            ["stop"],
            plivo(".", finalize=True),
            plivo("", finalize=True),
            m(type="Results", is_final=True, channel={"alternatives": []}),
            m(type="Error", code=7, message="odd"),
            m(type="error", description="odder"),
            ["settings", {"languages": FIVE}],
            ["user_started"],
            ["settings", {"language": "hi", "keyterms": ["a", "b c"], "endpointing": 300}],
            ["audio", 160],
            ["user_stopped"],
            plivo("\u0939\u093e\u0901"),
            ["end"],
        ],
    },
    {
        "options": {"base_url": "wss://p.test"},
        "settings": {"languages": ["en-US", "hi", "en", "tlh"], "punct_hold": 200, "keyterms": []},
        "steps": [
            plivo("yes", languages=["en"]),
            plivo("no", languages=["zz"]),
            plivo("so", final=False, languages=[]),
        ],
    },
    {"steps": [["close", 1008, "no such model"], ["audio", 160], ["wait", 300]]},
    {"steps": [["close", 1011, "oops"], ["wait", 200], ["audio", 160]]},
    {"greetings": [403], "steps": [["audio", 160]]},
    {"steps": [["end"]]},
    {"steps": [["audio", 160], ["wait", 5500]]},
]

PLIVO_HTTP = [
    {
        "steps": [
            ["speak", 4800, [[200, {"channels": [{"transcript": ", Hello."}], "language": "hi"}]]],
            ["speak", 4800, [[200, {"channels": []}]]],
            ["speak", 4800, [[200, {"channels": [{"transcript": ".."}]}]]],
            ["speak", 4800, [[200, [1]]]],
            ["speak", 4800, [[404, "no such model"]]],
            ["settings", {"languages": FIVE}],
            ["settings", {"languages": ["en", "hi-IN"], "keyterms": ["x", "y"]}],
            ["speak", 4800, [[200, {"channels": [{"transcript": "Haan."}], "language": "hi"}]]],
            ["speak", 4800, [[401, "who?"]]],
            ["speak", 4800, [[200, {}]]],
        ]
    }
]


def inworld(transcript: str, final=False, **more):
    return m(result={"transcription": {"transcript": transcript, "isFinal": final, **more}})


INWORLD = [
    {
        "steps": [
            ["audio", 160],
            ["stop"],
            inworld("hel"),
            ["stop"],
            inworld("Hello.", True),
            ["stop"],
            inworld("so"),
            inworld("", True),
            inworld(""),
            m(result={"usage": {}}),
            m(error={"code": 13, "message": "server"}),
            m(error={"message": "what"}),
            m(error={"code": 5}),
            ["user_started"],
            ["settings", {"speaker_format": "{text}"}],
            ["settings", {"language": "pt-BR", "prompts": ["a", "b"]}],
            ["user_stopped"],
            ["end"],
        ]
    },
    {
        "settings": {
            "language": None,
            "end_of_turn_confidence_threshold": 0.4,
            "vad_threshold": 0.5,
            "min_end_of_turn_silence_when_confident": 200,
            "max_turn_silence": 900,
            "diarize": True,
            "speaker_format": "{speaker}: {text}",
            "extra": {"modelId": "other", "voiceProfile": {"a": 1}},
        },
        "steps": [
            inworld(
                "Hi there. Yes?",
                True,
                wordTimestamps=[
                    {"word": "Hi", "speaker": 1},
                    {"word": "there.", "speaker": 1},
                    {"word": "Yes?", "speaker": 2},
                ],
            ),
            m(error={"code": 7, "message": "no"}),
        ],
    },
    {"greetings": [401], "steps": []},
]


def zoom(transcript, **more):
    return m(type="transcription.completed", transcript=transcript, **more)


SPEECH = m(type="input_audio_buffer.speech_started")
UPDATED = [{"type": "session.updated"}]
ZOOM_AI = [
    {
        "greetings": [UPDATED],
        "bye": {"on": "session.close", "messages": [zoom("Last.", language="en-US")[1], {"type": "session.closed"}]},
        "steps": [
            ["audio", 160],
            SPEECH,
            SPEECH,
            zoom("[speaker_1] Hello [spk_2]  there. [Channel3]", language="en-US"),
            zoom("On its own."),
            SPEECH,
            zoom(" [speaker 4] "),
            m(type="error", error={"code": 5, "message": "odd", "fatal": True}),
            m(type="error"),
            ["stop"],
            SPEECH,
            ["settings", {"language": "ja"}],
            zoom("[speaker x] a [speaker 12"),
            ["wait", 50],
            SPEECH,
            ["audio", 160],
            ["wait", 1700],
            ["wait", 700],
            zoom("Late."),
            SPEECH,
            ["end"],
        ],
    },
    {
        "options": {"should_interrupt": False},
        "settings": {
            "language": "pt",
            "model": "scribe-2",
            "silence_duration_ms": None,
            "diarization": True,
            "language_detection": "auto",
            "vocabulary": ["Pipecat"],
            "text_polishing": True,
            "speaker_format": "{speaker}: {text}",
            "extra": {"config": {"profanity": True}, "audio": {"channels": 1, "format": "x"}, "type": "no"},
        },
        "steps": [
            zoom("um hello", language="de-DE", speaker="A", outputs={"text_polishing": {"text": "Hello."}}),
            zoom("um hello", language=None, outputs={"text_polishing": {"text": " [polishing_failed: x]"}}),
            zoom(
                "Hi. Yes?",
                language="zz",
                speaker_segments=[
                    {"transcript": "[speaker_1] Hi.", "speaker": "A"},
                    {"transcript": "Yes?", "speaker": "B"},
                    7,
                ],
            ),
            SPEECH,
            ["close", 1011, "bye"],
            ["wait", 100],
            zoom("After."),
        ],
    },
    {
        "greetings": [UPDATED],
        "options": {"vad_force_turn_endpoint": True},
        "settings": {"diarization": True, "extra": {"turn_detection": {"type": "x"}}},
        "steps": [
            SPEECH,
            ["stop"],
            zoom("Hi. Yes?", speaker_segments=[{"transcript": "Hi.", "speaker": 1}, {"transcript": "Yes?", "speaker": 2}]),
            ["stop"],
            zoom(""),
            zoom("More."),
        ],
    },
    {
        "greetings": [[{"type": "error", "error": {"code": 40, "message": "bad model", "fatal": True}}]],
        "steps": [["audio", 160]],
    },
    {"greetings": [500, UPDATED], "steps": [["wait", 900]]},
    {"greetings": [UPDATED], "steps": [["audio", 160], SPEECH, zoom("Hi."), ["wait", 16000]]},
]

FAL = [
    {
        "steps": [
            ["speak", 4800, [[200, {"text": " Hello. ", "chunks": []}]]],
            ["speak", 4800, [[200, {"text": " "}]]],
            ["speak", 4800, [[200, {}]]],
            ["speak", 4800, [[422, "bad audio"]]],
            ["settings", {"language": "pt-BR"}],
            ["speak", 4800, [[200, {"text": "Oi."}]]],
            ["settings", {"language": None}],
            ["speak", 4800, [[200, {"text": "Hm."}]]],
            ["speak", 4800, [[401, "no"]]],
            ["speak", 4800, [[200, {"text": "Still here."}]]],
        ]
    },
    {
        "options": {"task": "translate", "chunk_level": "word", "version": None},
        "steps": [["speak", 4800, [[200, {"text": "Yes"}]]]],
    },
]

VOXTRAL = [
    {
        "type": "session.created",
        "session": {
            "request_id": "r",
            "model": "m",
            "audio_format": {"encoding": "pcm_s16le", "sample_rate": 16000},
        },
    }
]
MISTRAL = [
    {
        "greetings": [VOXTRAL],
        "steps": [
            ["start"],
            ["audio", 160],
            m(type="transcription.text.delta", text="Hel"),
            m(type="transcription.text.delta", text="lo"),
            ["stop"],
            m(type="transcription.language", audio_language="fr"),
            m(
                type="transcription.done",
                text="Hello.",
                model="m",
                usage={},
                language="fr",
            ),
            m(type="transcription.text.delta", text="And"),
            ["start"],
            m(type="transcription.text.delta", text="Or"),
            m(type="transcription.done", text="", model="m", usage={}, language=None),
            m(type="error", error={"message": "odd", "code": 1}),
            ["settings", {"language": "fr", "model": "voxtral-next"}],
            ["audio", 160],
            ["close", 1000, ""],
            ["audio", 160],
            ["wait", 100],
            ["audio", 160],
            ["end"],
        ],
    },
    {
        "greetings": [VOXTRAL],
        "options": {"target_streaming_delay_ms": 480, "base_url": "https://m.test"},
        "settings": {"model": "voxtral-next", "language": "pt-BR", "context_bias": ["Pipecat", "Daily"]},
        "steps": [],
    },
    {"greetings": [VOXTRAL], "settings": {"language": "fr", "context_bias": ["x"]}, "steps": []},
    {
        "greetings": [[{"type": "error", "error": {"message": "bad key", "code": 401}}], VOXTRAL],
        "steps": [],
    },
]


def sarvam(transcript: str, language=None):
    return m(
        type="data",
        data={
            "request_id": "r",
            "transcript": transcript,
            "language_code": language,
            "metrics": {"audio_duration": 1.5, "processing_latency": 0.25},
        },
    )


def signal(kind: str):
    return m(type="events", data={"signal_type": kind, "occured_at": 1.5})


SARVAM = [
    {
        "steps": [
            ["audio", 160],
            ["stop"],
            sarvam("\u0928\u092e\u0938\u094d\u0924\u0947 ", "hi-IN"),
            sarvam("ok", "od-IN"),
            sarvam("ok", "xx-IN"),
            sarvam("ok"),
            sarvam("  ", "hi-IN"),
            m(type="error", data={"message": "odd", "code": "x"}),
            ["settings", {"model": "saaras:v3"}],
            ["settings", {"language": "or"}],
            sarvam("ok"),
            ["close", 1011, "bye"],
            ["wait", 200],
            ["audio", 160],
            ["end"],
        ]
    },
    {
        "options": {"mode": "translate", "keyterms": ["Pipe cat", "\u0928\u092e"]},
        "settings": {
            "model": "saaras:v3",
            "language": "en-US",
            "vad_signals": True,
            "high_vad_sensitivity": False,
            "positive_speech_threshold": 0.6,
            "negative_speech_threshold": 0.25,
            "min_speech_frames": 3,
            "first_turn_min_speech_frames": 4,
            "negative_frames_count": 5,
            "negative_frames_window": 6,
            "start_speech_volume_threshold": -40.0,
            "interrupt_min_speech_frames": 7,
            "pre_speech_pad_frames": 8,
            "num_initial_ignored_frames": 9,
        },
        "steps": [
            ["audio", 160],
            signal("START_SPEECH"),
            ["stop"],
            signal("END_SPEECH"),
            sarvam("Hello."),
            signal("START_SPEECH"),
            ["settings", {"min_speech_frames": 10}],
            signal("START_SPEECH"),
            ["close", 1011, "bye"],
            ["wait", 200],
        ],
    },
    {"settings": {"vad_signals": False}, "steps": [["close", 4000, "bad mode"], ["wait", 200], ["audio", 160]]},
    {
        "options": {"keepalive_timeout": 0.5, "keepalive_interval": 0.2},
        "steps": [
            ["audio", 160],
            ["wait", 900],
        ],
    },
    {
        "steps": [
            ["close", 1011, "bye"],
            ["wait", 100],
            ["close", 1011, "bye"],
            ["wait", 100],
            ["close", 1011, "bye"],
            ["wait", 100],
            ["audio", 800],
        ],
    },
    {"greetings": [401, []], "steps": [["audio", 160]]},
    {"greetings": [500, []], "steps": [["wait", 900], ["audio", 160]]},
]

BEGIN = [{"event": "session.begin", "request_id": "r1"}]
SARVAM_REALTIME = [
    {
        "greetings": [BEGIN],
        "steps": [
            ["audio", 500],
            ["audio", 1400],
            m(event="vad.speech_start"),
            m(event="vad.speech_start"),
            m(event="transcript.partial", text=" nam", language="hi"),
            m(event="transcript.partial", text=" ", language="hi"),
            m(event="vad.speech_end"),
            m(event="vad.speech_end"),
            m(event="transcript.partial", text="namaste", language="en", confidence=0.5),
            m(event="transcript.final", text=" Namaste. ", language="hi-IN", confidence=True, request_id="r2"),
            m(event="transcript.final", text=" "),
            m(event="transcript.final", text="Ok", language="zz"),
            ["start"],
            ["stop"],
            m(event="pong"),
            m(event="error", code="invalid_request", message="n\u00e4", is_fatal=False),
            ["settings", {"language": "hi", "threshold": 0.7, "keyterms": ["a", "b"], "prompt": None}],
            ["settings", {"language": None}],
            m(event="transcript.final", text="Auto", language=None),
            m(event="vad.speech_start"),
            m(event="transcript.partial", text="cut off", language="or"),
            ["close", 1011, "bye"],
            ["wait", 200],
            ["audio", 800],
            m(event="vad.speech_start"),
            m(event="session.end", request_id="r9"),
            m(event="transcript.final", text="End"),
            ["audio", 100],
            ["end"],
        ],
    },
    {
        "greetings": [BEGIN],
        "options": {"endpointing": "manual", "return_timestamps": True, "prefix_padding_ms": 100},
        "settings": {
            "model": "saaras:v3-realtime",
            "language": "te",
            "stream_type": "fast",
            "mode": "codemix",
            "prompt": "a b",
            "keyterms": ["\u0928\u092e", "x"],
            "threshold": 0.5,
        },
        "rate": 8000,
        "steps": [
            ["start"],
            ["audio", 1300],
            m(event="vad.speech_start"),
            ["close", 1011, "bye"],
            ["wait", 200],
            ["stop"],
            m(event="vad.speech_end"),
            m(event="transcript.final", text="Done", language="te"),
        ],
    },
    {
        "greetings": [BEGIN],
        "options": {"prefix_padding_ms": 100, "should_interrupt": False},
        "settings": {"silence_duration_ms": 300, "min_speech_duration_ms": 50, "threshold": 0.4, "language": "xx"},
        "steps": [m(event="error", code="quota_exceeded", is_fatal=True)],
    },
    {"greetings": [BEGIN], "steps": [["close", 4000, "bad"], ["wait", 200], ["audio", 800]]},
    {
        "greetings": [BEGIN],
        "options": {"keepalive_timeout": 0.5, "keepalive_interval": 0.2},
        "steps": [
            ["wait", 900],
        ],
    },
    {
        "greetings": [BEGIN],
        "steps": [
            m(event="vad.speech_start"),
            m(event="transcript.partial", text="cut", language="en-IN"),
            ["close", 1011, "bye"],
            ["wait", 100],
            ["close", 1011, "bye"],
            ["wait", 100],
            ["close", 1011, "bye"],
            ["wait", 100],
            ["audio", 800],
        ],
    },
    {"greetings": [BEGIN], "steps": [m(event="error", code="x", status_code=429, is_fatal=True), ["close", 1011, ""], ["wait", 200]]},
    {"greetings": [BEGIN], "steps": [m(event="error", code="x", status_code=401, is_fatal=True), ["close", 1011, ""], ["wait", 200]]},
    {"rate": 24000, "steps": [["audio", 800]]},
]


def said(transcript: str, language=None):
    return [200, {"request_id": "r", "transcript": transcript, "language_code": language}]


SARVAM_HTTP = [
    {
        "steps": [
            ["speak", 4800, [said(" Hello. ", "en-IN")]],
            ["speak", 4800, [said("ok")]],
            ["speak", 4800, [said(" ", "en-IN")]],
            ["settings", {"model": "saarika"}],
            ["settings", {"model": "saaras:v3", "language": "or"}],
            ["speak", 4800, [said("ok")]],
        ]
    },
    {
        "options": {"mode": "verbatim", "keyterms": ["\u0928", "x y"]},
        "settings": {"language": "hi"},
        "steps": [
            ["speak", 16000 * 31, [said("One", ""), said("two.", "od-IN")]],
            ["speak", 16000 * 31, [said(""), said("two.", "zz")]],
            ["speak", 16000 * 31, [said(""), said("", "hi-IN")]],
        ],
    },
]

CASES = [
    {"service": service, **case}
    for service, cases in {
        "gradium": GRADIUM,
        "smallest": SMALLEST,
        "xai": XAI,
        "together": TOGETHER,
        "openai_realtime": OPENAI_REALTIME,
        "meta": META,
        "plivo": PLIVO,
        "plivo_http": PLIVO_HTTP,
        "inworld": INWORLD,
        "zoom_ai": ZOOM_AI,
        "fal": FAL,
        "mistral": MISTRAL,
        "sarvam": SARVAM,
        "sarvam_realtime": SARVAM_REALTIME,
        "sarvam_http": SARVAM_HTTP,
    }.items()
    for case in cases
]
