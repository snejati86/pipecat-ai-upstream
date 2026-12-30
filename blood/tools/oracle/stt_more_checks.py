"""More scripts for tools/oracle/stt_more.py, in the form stt_more_cases.py describes.

These are the odd cases: values at the edge of what a setting or message can hold, members that are
missing or null, and connections that end or change at the wrong moment.
"""

from stt_more_cases import (
    BEGIN,
    CREATED,
    READY,
    SPEECH,
    TRANSCRIPTION,
    UPDATED,
    VOXTRAL,
    inworld,
    m,
    plivo,
    said,
    sarvam,
    signal,
    zoom,
)

# What Python prints and JSON does not.
ODD = {
    "f": 1.0,
    "big": 1e300,
    "small": 1e-7,
    "e16": 1e16,
    "int": 12345678901234567890,
    "n": -3,
    "quotes": "it's \"q\"",
    "ctl": "a\u0001b\u007f\u00e9\u200b\u0928\\",
    "l": [None, True, 0.1, {}],
}

GRADIUM_READY = [{"type": "ready"}]
GRADIUM = [
    {
        "greetings": [GRADIUM_READY],
        "asks": True,
        "steps": [
            m(type="error", **ODD),
            m(type="text", text=""),
            ["stop"],
            m(type="flushed", flush_id=None),
            ["wait", 150],
            m(type="text", text="kept"),
            ["settings", {"language": "de"}],
            m(type="text", text="new"),
            m(type="flushed", flush_id="1"),
            ["wait", 150],
            m(type="text", text="open"),
            ["end"],
        ],
    },
    # Settings that come while the new connection waits for the server's answer.
    {
        "greetings": [GRADIUM_READY, [{"type": "log"}], GRADIUM_READY],
        "asks": True,
        "steps": [
            ["close", 1011, "bye"],
            ["wait", 100],
            ["settings", {"language": "fr"}],
            ["audio", 1280],
            ["stop"],
        ],
    },
    {
        "greetings": [GRADIUM_READY],
        "asks": True,
        "options": {"enable_turn_detection": True},
        "settings": {"post_flush_cooldown_frames": 0, "eot_threshold": 0.8},
        "steps": [
            m(type="step", vad=[{"horizon_s": 3.0, "inactivity_prob": 0.8}]),
            m(type="step", vad=[{"horizon_s": 2.0, "inactivity_prob": 0.1}, {"horizon_s": 4.0, "inactivity_prob": 0.9}]),
            m(type="text", text="Hi"),
            m(type="step", vad=[{"horizon_s": 3.0, "inactivity_prob": 0.85}]),
            m(type="flushed", flush_id=1),
            ["wait", 150],
            m(type="step", vad=[{"horizon_s": 3.0, "inactivity_prob": 0.1}]),
            ["end"],
        ],
    },
]

SMALLEST = [
    {
        "settings": {"diarize": True, "speaker_format": "{speaker}: {text}", "keywords": None, "format": None},
        "steps": [
            m(transcript=None, is_final=True),
            m(transcript="One", is_final=1, language=None, words=[]),
            m(transcript="Two", is_final=True, words=None),
            m(
                transcript="Three four",
                is_final=True,
                words=[{"word": "Three", "speaker": "A"}, {"word": "four"}, {"word": "five", "speaker": None}],
            ),
            m(transcript="Six", is_final=True, words=[{"speaker": 2}, {"word": "Six", "speaker": 0}]),
        ],
    },
    {"settings": {"language": "multi"}, "steps": [["close", 1000, ""], ["wait", 100], ["audio", 160]]},
]

XAI = [
    {
        "greetings": [[{"type": "transcript.created"}]],
        "settings": {"language": None, "speaker_format": "{speaker}: {text}", "keyterm": []},
        "steps": [
            m(type="transcript.partial", text=None, is_final=True, speech_final=True),
            m(type="transcript.partial", text="  ", is_final=False),
            m(type="transcript.partial", text="a", speech_final=True),
            m(type="transcript.done", text=" b ", words=[{"text": "b", "speaker": 1}]),
            m(type="error", message=None),
            m(type="error", **ODD),
            m(type="error", message={"a": 1.5}),
            ["close", 1000, "done"],
            ["wait", 100],
            ["audio", 160],
        ],
    },
]

TOGETHER = [
    {
        "settings": {"model": None, "language": None},
        "steps": [
            m(type=f"{TRANSCRIPTION}.failed", error=None),
            m(type=f"{TRANSCRIPTION}.failed", error=ODD),
            m(type=f"{TRANSCRIPTION}.completed", transcript=" \u3000"),
            m(type="error", error={"code": None, "message": 1e16}),
            ["wait", 100],
        ],
    },
    {"settings": {"model": "a b&c/\u00e9"}, "steps": []},
]

OPENAI_REALTIME = [
    {
        "greetings": [CREATED],
        "options": {"turn_detection": False},
        "settings": {"language": "zh-Hant-TW", "prompt": "", "delay": ""},
        "steps": [
            ["start"],
            ["stop"],
            m(type=f"{TRANSCRIPTION}.completed", transcript=" "),
            m(type=f"{TRANSCRIPTION}.failed", error={"message": None}),
            m(type=f"{TRANSCRIPTION}.failed", error={"code": 1}),
            m(type="session.updated"),
            ["settings", {"model": "gpt-realtime-whisper", "prompt": "x"}],
            ["settings", {"model": "gpt-4o-transcribe"}],
            ["settings", {"noise_reduction": None}],
            ["close", 1000, ""],
            ["wait", 100],
            ["settings", {"language": None}],
            ["audio", 320],
        ],
    },
]

META = [
    {
        "greetings": [READY],
        "asks": True,
        "rate": 8000,
        "settings": {"language_bias": ["en", "fr"], "keywords": [], "speaker_format": "{speaker}|{speaker_number}|{text}"},
        "steps": [
            ["audio", 1],
            ["audio", 2],
            ["audio", 3000],
            m(type="speaker", label="Z"),
            m(type="speechComplete", transcript="Before any start."),
            m(type="speechStart", turnId="t"),
            m(type="speaker", label=7),
            m(type="speaker", label=""),
            m(type="speechComplete", transcript="Two labels.", turnId="t"),
            m(type="speechStart", turnId=1),
            m(type="speaker", label=7),
            m(type="speechComplete", transcript="One.", turnId=1.0),
            m(type="speechStart", turnId=2),
            m(type="speaker", label="Q"),
            m(type="speechComplete", transcript="Null.", turnId=None),
            m(type="transcript", transcript=" ", final=False),
            m(type="error", message=None),
            m(type="error", **ODD),
            ["close", 1000, "x"],
            ["wait", 100],
            m(type="speechComplete", transcript="Two.", turnId=2),
        ],
    },
    {"greetings": [READY], "asks": True, "rate": 24000, "steps": [["audio", 1], ["audio", 7], ["audio", 480], ["audio", 480]]},
    {"greetings": [READY], "asks": True, "settings": {"mode": "PUSH_TO_TALK"}, "steps": [m(type="transcript", transcript=" ", final=True), m(type="speechComplete", transcript="Both.")]},
    {"greetings": [[{"type": "error", "message": None}]], "asks": True, "steps": []},
    {"greetings": [[{"sessionId": None}]], "asks": True, "steps": [["audio", 160]]},
]

PLIVO = [
    {
        "bye": {"on": "CloseStream", "messages": [plivo("Last.", finalize=True)[1]], "close": True},
        "settings": {"language": None, "keyterms": ["", "a,b", "\u00e9"], "punct_hold": None},
        "steps": [
            plivo(". . . Dots"),
            plivo("?! \u0964\u0964 x"),
            plivo(".a"),
            plivo("a."),
            plivo("\u00bd"),
            plivo("_"),
            plivo("\u00a0,\u00a0b\u00a0"),
            plivo("-, c"),
            m(type="Results", is_final=True, channel={"alternatives": [{"transcript": None}]}),
            m(type="Results", is_final=True),
            m(type="Results", is_final=False, from_finalize=True, channel={"alternatives": [{"transcript": "part"}]}),
            m(type="Error"),
            m(type="Error", message="", description=ODD["quotes"]),
            m(type="Error", code=1.0, message=[1.0]),
            ["stop"],
            ["close", 1011, "x"],
            ["wait", 100],
            plivo("New.", finalize=True),
            ["end"],
        ],
    },
    {"steps": [["close", 1008, ""], ["wait", 200], ["audio", 160]]},
    {"settings": {"languages": ["hi-IN", "hi"]}, "steps": [plivo("x", languages=["hi", "en"]), plivo("y", languages=None)]},
]

PLIVO_HTTP = [
    {
        "options": {"base_url": "https://p.test"},
        "settings": {"language": "hi-IN", "keyterms": []},
        "steps": [
            ["speak", 4800, [[200, {"channels": [{"transcript": None}]}]]],
            ["speak", 4800, [[200, {"channels": [{"transcript": "a"}, {"transcript": "b"}], "language": "en"}]]],
            ["speak", 4800, [[200, "null"]]],
            ["speak", 4800, [[201, "created"]]],
            ["speak", 4800, [[503, ""]]],
            ["speak", 4800, [[402, "pay"]]],
            ["settings", {"languages": ["en", "hi"]}],
            ["speak", 4800, [[200, {"channels": [{"transcript": "a"}]}]]],
            ["speak", 4800, [[200, {"channels": [{"transcript": "a"}], "language": "zz"}]]],
            ["settings", {"languages": None}],
            ["speak", 4800, [[200, {"channels": [{"transcript": "c"}], "language": "en"}]]],
            ["speak", 4800, [[200, {"channels": [{"transcript": "d"}]}]]],
            ["end"],
        ],
    },
]

INWORLD = [
    {
        "steps": [
            m(error={"code": 16, "message": "key"}),
            ["audio", 160],
        ],
    },
    {
        "settings": {"language": "en-GB", "diarize": False, "prompts": [], "vad_threshold": 0},
        "steps": [
            m(error={"code": 1e300, "message": None}),
            m(error={"code": 14, "message": "gone"}),
            m(error={"code": "16", "message": "text"}),
            m(error={"code": 7.5, "message": "half"}),
            m(error={"code": True}),
            m(error=ODD),
            inworld("part"),
            ["close", 1011, "x"],
            ["wait", 100],
            ["stop"],
            inworld(None, True),
            inworld("new"),
            ["stop"],
            inworld("", True),
            m(result=None),
        ],
    },
]

CLOSED = {"type": "session.closed"}
ZOOM_AI = [
    # A session the server closed before must not end the wait for a later one's last words.
    {
        "greetings": [UPDATED],
        "bye": {"on": "session.close", "messages": [{"type": "what"}, zoom("Last.")[1], CLOSED]},
        "steps": [
            ["audio", 160],
            m(**CLOSED),
            ["close", 1000, ""],
            ["wait", 100],
            zoom("Between."),
            ["end"],
        ],
    },
    {
        "greetings": [UPDATED],
        "settings": {"silence_duration_ms": 0},
        "steps": [["audio", 160], SPEECH, ["wait", 1700]],
    },
    {
        "greetings": [UPDATED],
        "settings": {"silence_duration_ms": 550.0, "language": None},
        "steps": [
            SPEECH,
            ["audio", 160],
            ["wait", 1700],
            zoom(None),
            zoom("a", language="", speaker=None),
            zoom("x [speaker_1][spk_2] y[speaker] z [SPK_10]  w"),
            zoom("[speaker__1] a [speaker 1 ] b [channel 1] c [channel_1] d [spk1] e"),
            zoom("[speaker_\u0967] nine [speaker\u00b2] ten"),
            m(type="error", error=None),
            m(type="error", error=ODD),
            ["end"],
        ],
    },
    {
        "greetings": [UPDATED],
        "settings": {"diarization": True, "text_polishing": True, "speaker_format": "<{speaker}> {text}"},
        "steps": [
            zoom("raw", speaker="A", outputs={"text_polishing": {"text": ""}}),
            zoom("raw", speaker="A", outputs={"text_polishing": {"text": None}}),
            zoom("raw", outputs=None, speaker_segments=[]),
            zoom("a b", speaker_segments=[{"transcript": "a", "speaker": None}, {"transcript": "b", "speaker": "B"}]),
            zoom("a b", outputs={"text_polishing": {"text": "A b."}}, speaker_segments=[{"transcript": " ", "speaker": "A"}]),
            zoom("a b", speaker_segments=[{"transcript": "a", "speaker": "B"}, {"transcript": "b", "speaker": "B"}]),
        ],
    },
    {
        "greetings": [UPDATED],
        "options": {"vad_force_turn_endpoint": True},
        "steps": [["stop"], m(type="error", error={"fatal": True, "message": "late"}), ["close", 1011, ""], ["wait", 100], zoom("After."), ["end"]],
    },
]

FAL = [
    {
        "settings": {"language": "zh-Hant"},
        "steps": [
            ["speak", 4800, [[200, "null"]]],
            ["speak", 4800, [[200, []]]],
            ["speak", 4800, [[201, "created"]]],
            ["speak", 4800, [[500, ""]]],
            ["speak", 1, [[200, {"text": "Tiny.", "n": 1.0}]]],
            ["end"],
        ],
    },
]

MISTRAL = [
    {
        "greetings": [VOXTRAL],
        "options": {"base_url": "https://m.test/api/"},
        "steps": [
            m(type="error", error={"message": {"detail": "deep"}, "code": 1}),
            m(type="transcription.text.delta", text="kept "),
            ["close", 1011, "bye"],
            ["stop"],
            ["audio", 160],
            ["wait", 100],
            m(type="transcription.text.delta", text="on"),
            m(type="transcription.done", text="Kept on.", model="m", usage={}, language=None),
            ["end"],
        ],
    },
    {
        "greetings": [VOXTRAL],
        "settings": {"model": "voxtral-next", "language": "ZH-hant", "context_bias": []},
        "steps": [["settings", {"context_bias": ["a"]}], ["settings", {"language": None}], ["settings", {"language": None}]],
    },
    {"greetings": [401, VOXTRAL], "steps": [["wait", 900], ["audio", 160]]},
    # Every kind of failure leaves it to the next audio to try again.
    {"greetings": [VOXTRAL, 403, 500, VOXTRAL], "steps": [["close", 1011, ""], ["audio", 160], ["wait", 100], ["audio", 160], ["wait", 900], ["audio", 160]]},
]

SARVAM = [
    {
        "settings": {"vad_signals": True},
        "steps": [
            signal("END_SPEECH"),
            signal("START_SPEECH"),
            sarvam("one", "en-US"),
            sarvam("two", "or-IN"),
            sarvam("three", "unknown"),
            sarvam("four", ""),
            ["settings", {"vad_signals": False}],
            ["stop"],
            ["end"],
        ],
    },
    {
        "settings": {"language": "bn-IN", "positive_speech_threshold": 1.0, "min_speech_frames": 0},
        "steps": [
            sarvam("five", ""),
            sarvam("six", "unknown"),
            ["settings", {"language": None}],
            sarvam("seven"),
            ["close", 1000, ""],
            ["wait", 200],
            ["audio", 160],
        ],
    },
]

# Its SDK connects without upstream's count of failed handshakes, which would end this sooner.
SARVAM += [
    {"greetings": [500], "steps": [["wait", 900], ["wait", 1500], ["wait", 3000], ["wait", 6100], ["audio", 160]]},
    {"greetings": [[], 401], "steps": [["close", 1011, ""], ["settings", {"language": "hi"}], ["audio", 160]]},
    {"greetings": [503, 503, []], "steps": [["settings", {"language": "hi"}], ["wait", 900], ["audio", 160]]},
]

SARVAM_REALTIME = [
    {
        "greetings": [[{"event": "session.begin"}]],
        "settings": {"language": "en-IN", "threshold": 1.0, "keyterms": [], "prompt": ""},
        "steps": [
            m(event="transcript.final", text="A", language="en", confidence=0),
            m(event="transcript.final", text="B", language="od", confidence="high", request_id=None),
            m(event="transcript.final", text="C", language="auto"),
            m(event="transcript.final", text="D", language="hi-in"),
            m(event="transcript.final", text=None, language="hi"),
            m(event="error", **ODD),
            m(event="error", code="invalid_model", is_fatal=1),
            m(event="error", code="invalid_model", status_code=True, is_fatal=True),
            ["audio", 800],
        ],
    },
    {
        "greetings": [BEGIN],
        "steps": [
            ["settings", {"stream_type": "fast", "mode": "translate", "keyterms": None, "silence_duration_ms": 100, "model": "saaras:v3-realtime"}],
            m(event="vad.speech_start"),
            ["audio", 1000],
            m(event="vad.speech_end"),
            ["close", 1000, ""],
            ["wait", 100],
            m(event="transcript.final", text="After", language="hi"),
            m(event="vad.speech_end"),
            ["settings", {"language": "od-IN"}],
            m(event="transcript.final", text="E"),
            m(event="transcript.partial", text="left"),
            ["end"],
        ],
    },
    {"greetings": [401, BEGIN], "steps": [["wait", 900], ["audio", 800]]},
]

SARVAM_HTTP = [
    {
        "steps": [
            ["speak", 4800, [said("ok", "unknown")]],
            ["speak", 4800, [said("ok", "or-IN")]],
            ["speak", 16000 * 31, [said(" ", "hi-IN"), said("b", "ta-IN")]],
            ["speak", 16000 * 60 - 8000, [said("a", None), said("b", None)]],
            ["speak", 4800, [said("Yes.", "en-US")]],
            ["end"],
        ]
    },
]

OPENING = {
    "gradium": GRADIUM_READY,
    "xai": [{"type": "transcript.created"}],
    "openai_realtime": CREATED,
    "meta": READY,
    "zoom_ai": UPDATED,
    "mistral": VOXTRAL,
    "sarvam_realtime": BEGIN,
}


def outage(service: str) -> list:
    """What each streaming service does when its server fails a while, and is asked for changes meanwhile."""
    opening = OPENING.get(service, [])
    asks = {"asks": True} if service in ("gradium", "meta") else {}
    return [
        {
            "greetings": [opening, 500, opening],
            **asks,
            "steps": [
                ["user_started"],
                ["close", 1011, "down"],
                ["settings", {"language": "hi"}],
                ["audio", 1600],
                ["user_stopped"],
                ["wait", 1000],
                ["audio", 1600],
                ["end"],
            ],
        },
        {"greetings": [opening, 500], **asks, "steps": [["close", 1011, "down"], ["end"]]},
    ]


CHECKS = [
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
    for case in cases + ([] if service in ("plivo_http", "fal", "sarvam_http") else outage(service))
]
