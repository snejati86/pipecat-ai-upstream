"""Cases for stt_streaming.py of messages no provider should send, unusual settings, and metrics."""

NOT_OBJECTS = ["[1]", "5", "null", '"text"']


def said(*messages):
    return [["message", m] for m in messages]


def one_each(server, *messages, after):
    """A case for each message, with a proper one after it to show whether the stream goes on."""
    return [server | {"steps": [*said(m, after), ["cancel"]]} for m in messages]


# Cartesia

_heard = {"type": "transcript", "text": "after", "is_final": True}

cartesia = [
    *one_each(
        {},
        *NOT_OBJECTS,
        {"type": "transcript", "text": "hi", "is_final": True, "language": 7},
        {"type": "transcript", "text": None, "is_final": True},
        {"type": "transcript", "text": "hi", "is_final": None},
        {"type": 5},
        after=_heard,
    ),
    {
        "metrics": True,
        "steps": [
            ["start"],
            ["audio", 160],
            ["stop", 0.2],
            *said({"type": "transcript", "text": "", "is_final": True}, _heard),
            ["start"],
            ["stop", 0.2],
            ["wait", 2.2],
            *said(_heard),
            ["start"],
            *said({"type": "transcript", "text": "hi"}),
            ["stop", 0.2],
            ["end"],
        ],
    },
    *[
        {"options": {"base_url": url}, "steps": [["cancel"]]}
        for url in [
            "http://plain.test/x",
            "WSS://Up.Test:8443",
            "host.test/path//x",
            "http//x",
            "1ws://digit.test",
            "//no-scheme.test/x",
            "api.test?x=1",
            "wss://q.test?x=1",
            "caf\u00e9//x",
        ]
    ],
    *[
        {"settings": {"min_volume": low, "max_silence_duration_secs": high}, "steps": [["cancel"]]}
        for low, high in [(1e-05, 1e16), (0.0001, 123456789.0), (1e-7, 1e22), (0.1, 3.0), (1, 2)]
    ],
]

# Cartesia Turns

_patient = {"options": {"watchdog_min_timeout": 60.0}, "on_open": [{"type": "connected", "request_id": "r"}]}
_ending = _patient | {"replies": [['"close"', "close"]]}
_turn = {"type": "turn.end", "transcript": "after"}

cartesia_turns = [
    *one_each(
        _ending,
        *NOT_OBJECTS,
        {"type": "turn.start", "transcript": 5},
        {"type": "turn.update", "transcript": None},
        {"type": "turn.end", "transcript": "hi", "languages": 5},
        {"type": "turn.end", "transcript": "hi", "languages": [5]},
        {"type": "turn.end", "transcript": "hi", "languages": [{"language": None}]},
        {"type": "turn.end", "transcript": "hi", "languages": [{}]},
        {"type": "error", "message": 5, "error_code": 6, "status_code": "401"},
        {"type": "error", "message": None, "error_code": None, "status_code": 402},
        after=_turn,
    ),
    _ending
    | {
        "metrics": True,
        "steps": [
            ["start"],
            *said({"type": "turn.start", "transcript": "a"}),
            ["stop", 0.2],
            *said({"type": "turn.end", "transcript": "a b"}),
            ["start"],
            ["stop", 0.2],
            *said({"type": "turn.start", "transcript": "c"}, {"type": "turn.update", "transcript": "c d"}),
            ["drop"],
            ["wait", 2.5],
            ["end"],
        ],
    },
    _ending | {"settings": {"language_hints": ["en", "xx"]}, "steps": []},
    _ending | {"steps": [["settings", {"language_hints": ["es", "xx"]}], *said(_turn), ["cancel"]]},
]

# ElevenLabs

_segment = [["start"], ["audio", 1600], ["stop", 0.2]]


def _bodies(*bodies, **extra):
    return extra | {
        "http": [{"status": 200, "body": b} for b in bodies],
        "steps": [step for _ in bodies for step in _segment] + [["end"]],
    }


elevenlabs = [
    _bodies("[]"),
    _bodies("null"),
    _bodies("not json"),
    _bodies({"text": None}),
    _bodies({}),
    _bodies({"text": "a", "language_code": None}, {"text": "b", "language_code": ""}),
    _bodies({"text": " "}, {"text": "said"}, {"text": ""}, metrics=True),
    _bodies(
        {"text": "none"},
        {"text": "null", "words": None},
        {"text": "a b", "words": [{"text": "a", "speaker_id": "s"}, {"text": " ", "type": "spacing"}, {"text": "b"}]},
        {"text": "sound", "words": [{"text": "(sound)", "type": "audio_event", "speaker_id": "s"}]},
        settings={"diarize": True},
    ),
    _bodies(*[{"text": c, "language_code": c} for c in ("nor", "fil", "tgl", "cmn", "yue", "zho", "ell", "gle", "msa")]),
]

_committed = {"message_type": "committed_transcript", "text": "after"}

elevenlabs_realtime = [
    *one_each(
        {},
        *NOT_OBJECTS,
        {"message_type": "partial_transcript", "text": None},
        {"message_type": "partial_transcript"},
        {"message_type": "committed_transcript"},
        {"message_type": "committed_transcript_with_timestamps", "text": "hi", "language_code": None},
        {"message_type": 5},
        {"message_type": "error", "error": 5},
        {"message_type": "error", "error": {"a": None}},
        {},
        after=_committed,
    ),
    {
        "metrics": True,
        "steps": [["start"], ["audio", 160], ["stop", 0.2], *said(_committed), ["start"], ["stop", 0.2], ["wait", 2.2], ["end"]],
    },
    {
        "steps": [["start"], ["drop"], ["audio", 160], ["stop", 0.2], *said(_committed), ["cancel"]],
    },
]

# Gladia

_created = {"http": [{"status": 201, "body": {"url": "wss://gladia.test/session?token=t", "id": "session-1"}}] * 4}
_transcript = {
    "type": "transcript",
    "data": {"is_final": True, "utterance": {"text": "after", "language": "en", "words": []}},
}


def _said(data):
    return {"type": "transcript", "data": data}


gladia = [
    *one_each(
        _created,
        *NOT_OBJECTS,
        {},
        {"type": "transcript"},
        _said({"is_final": True}),
        _said({"is_final": True, "utterance": {"text": "hi"}}),
        _said({"is_final": True, "utterance": {"language": "en"}}),
        _said({"utterance": {"text": "hi", "language": "en"}}),
        _said({"is_final": True, "utterance": {"text": "hi", "language": None}}),
        _said({"is_final": True, "utterance": {"text": "hi", "language": "xx"}}),
        _said({"is_final": True, "utterance": {"text": "", "language": "en"}}),
        {"type": "audio_chunk", "acknowledged": True, "data": {}},
        {"type": "audio_chunk", "acknowledged": True, "data": {"byte_range": [0]}},
        {"type": "translation", "data": {}},
        {"type": "translation", "data": {"translated_utterance": {"language": "fr", "text": "a"}}},
        {"type": "translation", "data": {"original_language": "en", "translated_utterance": {"language": "fr"}}},
        {"type": "translation", "data": {"original_language": "en", "translated_utterance": {"text": "a"}}},
        {"type": "error", "error": 5},
        {"type": "error", "error": {"message": None}},
        after=_transcript,
    ),
    _created
    | {
        "metrics": True,
        "steps": [
            ["start"],
            ["audio", 160],
            ["stop", 0.2],
            *said(_transcript),
            ["start"],
            ["stop", 0.2],
            ["wait", 2.2],
            *said(_transcript),
            ["end"],
        ],
    },
]

# AssemblyAI

_goodbye = {"type": "Termination", "audio_duration_seconds": 1.0, "session_duration_seconds": 1.0}
_begin = {"on_open": [{"type": "Begin", "id": "s", "expires_at": 1}], "replies": [["Terminate", [_goodbye]]]}


def _aai(text="hi", drop=(), **extra):
    whole = {
        "type": "Turn",
        "turn_order": 0,
        "turn_is_formatted": True,
        "end_of_turn": True,
        "transcript": text,
        "end_of_turn_confidence": 0.9,
        "words": [],
    } | extra
    return {k: v for k, v in whole.items() if k not in drop}


_word = {"start": 0, "end": 1, "text": "hi", "confidence": 0.9, "word_is_final": True}

assemblyai = [
    *one_each(
        _begin,
        *NOT_OBJECTS,
        {"type": 5},
        _aai(None),
        _aai(drop=("transcript",)),
        _aai(drop=("words",)),
        _aai(drop=("end_of_turn",)),
        _aai(drop=("turn_order",)),
        _aai(words=[_word | {"speaker": "A"}]),
        _aai(words=[{"text": "hi"}]),
        _aai(words=5),
        _aai(language_code=5),
        _aai(language_code="es", language_confidence=None),
        {"type": "Error", "error_code": "1008", "error": "why"},
        {"type": "Error", "error_code": "abc", "error": "why"},
        {"type": "Error", "error_code": 1008, "error": "Not authorized"},
        {"type": "SpeechStarted"},
        after=_aai("after"),
    ),
    _begin
    | {
        "metrics": True,
        "steps": [
            ["start"],
            ["audio", 800],
            ["stop", 0.2],
            *said(_aai("", formatted=False), _aai("said")),
            ["start"],
            ["stop", 0.2],
            ["wait", 2.2],
            *said(_aai("late")),
            ["end"],
        ],
    },
    _begin
    | {
        "metrics": True,
        "options": {"vad_force_turn_endpoint": False},
        "steps": [
            *said({"type": "SpeechStarted", "timestamp": 1}, _aai("he", end_of_turn=False), _aai("hey")),
            *said({"type": "SpeechStarted", "timestamp": 1}, _aai("")),
            ["end"],
        ],
    },
]

assemblyai_sync = [
    _bodies("[]"),
    _bodies("null"),
    _bodies("not json"),
    _bodies({"text": None}),
    _bodies({}),
    _bodies({"text": " "}, {"text": "said"}, metrics=True),
    {
        "http": [
            {"status": 400, "body": b}
            for b in ("[]", "null", '"text"', {"error_code": None, "detail": "why"}, {"title": "", "detail": "why"}, "")
        ],
        "steps": [*_segment * 6, ["end"]],
    },
]

# Soniox


def _token(text, final=True, **extra):
    return {"text": text, "is_final": final, **extra}


_end = _token("<end>")
_tokens = {"tokens": [_token("after"), _end]}
_offer = {"type": "reconnect", "reconnect_url": "wss://resume.test/a", "reconnect_token": "t1"}
_resumed = {"type": "reconnected", "reconnect_token": "t2", "last_request": 0}

soniox = [
    *one_each(
        {},
        *NOT_OBJECTS,
        {"tokens": None},
        {"tokens": 5},
        {"tokens": [5]},
        {"tokens": [_token("a"), {"text": "b"}, _token("c"), _end]},
        {"tokens": [_token("a"), {"is_final": True}, _token("c"), _end]},
        {"tokens": [_token("a", None)]},
        {"tokens": [_token("a", language=5), _end]},
        {"tokens": [_token("a", language=""), _end]},
        {"tokens": [], "error_code": "402", "error_message": "why"},
        {"tokens": [], "error_code": True},
        after=_tokens,
    ),
    {
        "options": {"vad_force_turn_endpoint": False},
        "steps": [*said({"tokens": [{"text": "b"}, _token("c"), _end]}, _tokens), ["cancel"]],
    },
    {
        "metrics": True,
        "steps": [
            ["start"],
            ["audio", 160],
            ["stop", 0.2],
            *said({"tokens": [_token("a", False)]}, {"tokens": [_end]}, _tokens),
            ["start"],
            ["stop", 0.2],
            ["wait", 2.2],
            *said(_tokens),
            ["start"],
            ["stop", 0.2],
            ["interrupted"],
            ["wait", 2.2],
            *said(_tokens),
            ["end"],
        ],
    },
    *[
        {"settings": {"model": model}, "steps": [["assistant", "Hi."], ["cancel"]]}
        for model in ["stt-rt-v6-x", "stt-rt-v", "stt-rt-v+5", "stt-rt-v05", "stt-rt-v99999999999999999999", None]
    ],
    # The reply to a reconnect lacks something, or the connection closes after it.
    *[
        {
            "settings": {"enable_reconnect": True},
            "replies": [["enable_reconnect", [_offer]], ["last_seq", reply]],
            "steps": [["audio", 100], ["drop"], ["audio", 50], ["cancel"]],
        }
        for reply in (
            [{"type": "reconnected", "reconnect_token": "t2"}],
            [{"type": "reconnected", "last_request": 1}],
            ["not json"],
            ["[]"],
            [{"error_type": "busy", "error_message": "later"}],
        )
    ],
    {
        "settings": {"enable_reconnect": True},
        "replies": [["enable_reconnect", [_offer]], ["last_seq", [_resumed]]],
        "refuse": [0, 503],
        "steps": [["audio", 100], ["drop"], ["audio", 50], ["wait", 1.1], *said(_tokens), ["cancel"]],
    },
]

# Speechmatics

_ready = {
    "replies": [
        ["StartRecognition", [{"message": "RecognitionStarted", "id": "session-1"}]],
        ["EndOfStream", [{"message": "EndOfTranscript"}]],
    ]
}


def _spoken(text, **extra):
    return {"message": "AddSegment", "metadata": {"start_time": 0.0}, "segment": {"transcript": text, **extra}}


speechmatics = [
    *one_each(
        _ready,
        *NOT_OBJECTS,
        {},
        {"message": 5},
        {"message": "AddSegment", "segment": None},
        {"message": "AddSegment", "segment": {"transcript": None}},
        {"message": "AddSegment", "segment": {"transcript": "hi", "speaker": ""}, "metadata": None},
        {"message": "RecognitionStarted", "id": "again"},
        {"message": "AudioAdded"},
        {"message": "Error", "type": "job_error", "code": 1.5, "reason": None},
        after=_spoken("after"),
    ),
    _ready
    | {
        "metrics": True,
        "steps": [
            ["start"],
            ["audio", 160],
            ["stop", 0.2],
            *said(_spoken("said")),
            ["start"],
            ["stop", 0.2],
            ["wait", 2.2],
            *said(_spoken("late")),
            ["end"],
        ],
    },
    _ready
    | {
        "metrics": True,
        "settings": {"turn_detection_mode": "vad"},
        "steps": [
            *said({"message": "StartOfTurn"}, _spoken("a"), _spoken("b"), {"message": "EndOfTurn"}),
            *said({"message": "StartOfTurn"}),
            ["interrupted"],
            *said(_spoken("c")),
            ["end"],
        ],
    },
    *[
        _ready | {"options": {"base_url": url}, "steps": [["cancel"]]}
        for url in [
            "wss://sm.test",
            "wss://sm.test/v2//agent/",
            "wss://sm.test/agentx?a=b%20c&d=&e",
            "wss://sm.test?u=http://x/y",
            "wss://sm.test/?a=1&b=%zz&a=2&sm-sdk=mine",
        ]
    ],
    _ready
    | {
        "settings": {"speaker_active_format": "{ts}|{text}|{speaker_id}|{lang}"},
        "steps": [
            *said(_spoken("a", speaker="S1") | {"metadata": {"start_time": 1e-05}}),
            *said(_spoken("b {text}") | {"metadata": {"start_time": 3}}),
            *said(_spoken("c") | {"metadata": {}}),
            ["end"],
        ],
    },
    # Told to finalize twice, then a session that ends while the server says goodbye.
    _ready | {"steps": [["start"], ["stop", 0.2], ["start"], ["stop", 0.2], *said(_spoken("one"), _spoken("two")), ["end"]]},
]

# Connections that keep failing, told in the words of `WebsocketService`.
for _cases, _server in [(cartesia, {}), (gladia, _created), (soniox, {})]:
    _cases.append(_server | {"steps": [*[["drop"]] * 4, ["audio", 160], ["cancel"]]})
    # The waits between attempts are random within these.
    _cases.append(_server | {"refuse": [0, 503, 503], "steps": [["drop"], ["wait", 0.9], ["wait", 1.6], ["cancel"]]})

CASES = {
    "assemblyai": assemblyai,
    "assemblyai_sync": assemblyai_sync,
    "cartesia": cartesia,
    "cartesia_turns": cartesia_turns,
    "elevenlabs": elevenlabs,
    "elevenlabs_realtime": elevenlabs_realtime,
    "gladia": gladia,
    "soniox": soniox,
    "speechmatics": speechmatics,
}
