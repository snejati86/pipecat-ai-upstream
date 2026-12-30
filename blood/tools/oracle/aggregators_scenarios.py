"""Record upstream's paired context aggregators in the conversations of its own tests.

Run from blood/: python -W ignore tools/oracle/aggregators_scenarios.py > testdata/aggregators/scenarios.txt

The scenarios come from tests/test_context_aggregators_universal.py and tests/test_empty_user_turn.py, and carry the
names of those tests. The last group is about what upstream's tests leave out. A recording holds every frame and event, so it covers more than each test asserts. See
aggregators_lib.py for the format.
"""

import sys

from aggregators_lib import run_case
from turns_lib import ERRORS, run_virtual

SCENARIOS = []
SPEECH = {"start": "vad,trans", "stop": "speech:0.1:w", "stop_timeout": 0.2003}
FILTERED = {"start": "vad,trans", "stop": "speech:0.1:w,llm:1.2303:2.5101", "stop_timeout": 5.0}
PROPOSED = {"start": "ext", "stop": "ext:0.5:w", "stop_timeout": 5.0}


def scenario(name, config, *steps):
    """`steps` are (ms since the last one, where, *frames)."""
    now, played = 0, []
    for wait, where, *frames in steps:
        now += wait
        played.append((now, where, frames))
    SCENARIOS.append((name, config, played))


def tagged(kind, data):
    return {"__type__": kind, "__data__": data}


def heard(text, **more):
    return ["TranscriptionFrame", {"text": text, "user_id": "", "timestamp": "now", **more}]


def interim(text):
    return ["InterimTranscriptionFrame", {"text": text, "user_id": "", "timestamp": "now"}]


def message(role, content):
    return {"role": role, "content": content}


def append(*messages, **more):
    return ["LLMMessagesAppendFrame", {"messages": list(messages), **more}]


def update(*messages, **more):
    return ["LLMMessagesUpdateFrame", {"messages": list(messages), **more}]


def transform(way, arg=None, **more):
    return ["transform", {"way": way, "arg": arg, **more}]


def text(words, **more):
    return ["LLMTextFrame", {"text": words, **more}]


def spaced(words, spaces=True):
    return ["TextFrame", {"text": words, "includes_inter_frame_spaces": spaces}]


def tts(words, kind="word", **more):
    return ["TTSTextFrame", {"text": words, "text_type": kind, **more}]


def announced(*calls, group="group-1"):
    return ["FunctionCallsStartedFrame", {"function_calls": [list(c) for c in calls], "group_id": group}]


def begun(call, name="lookup", sync=True, group=None, arguments=None):
    return ["FunctionCallInProgressFrame", {
        "function_name": name, "tool_call_id": call, "arguments": arguments or {}, "cancel_on_interruption": sync,
        "group_id": group}]


def result(call, value, name="lookup", final=True, asks=None, **more):
    given = {"function_name": name, "tool_call_id": call, "arguments": {}, "result": value, **more}
    if not final or asks is not None:
        given["properties"] = tagged("pipecat.frames.frames.FunctionCallResultProperties", {"is_final": final, "run_llm": asks})
    return ["FunctionCallResultFrame", given]


def cancel(call, name="lookup", **more):
    return ["FunctionCallCancelFrame", {"function_name": name, "tool_call_id": call, **more}]


def metadata(kind, strategies=None):
    return ["metadata", {"kind": kind, "strategies": strategies}]


VAD_ON = ["VADUserStartedSpeakingFrame", {"start_secs": 0.2}]
VAD_OFF = ["VADUserStoppedSpeakingFrame", {"stop_secs": 0.2}]
USER_ON, USER_OFF = ["UserStartedSpeakingFrame", {}], ["UserStoppedSpeakingFrame", {}]
PROPOSE_ON, PROPOSE_OFF = ["ProposedUserStartedSpeakingFrame", {}], ["ProposedUserStoppedSpeakingFrame", {}]
BOT_ON, BOT_OFF = ["BotStartedSpeakingFrame", {}], ["BotStoppedSpeakingFrame", {}]
START, END = ["LLMFullResponseStartFrame", {}], ["LLMFullResponseEndFrame", {}]
RUN = ["LLMRunFrame", {}]
INTERRUPT = ["InterruptionFrame", {}]
COMMIT = ["LLMAssistantPushAggregationFrame", {}]
OVER = ["EndFrame", {}]
TTS_ON, TTS_OFF_RECORD = ["TTSStartedFrame", {"append_to_context": True}], ["TTSStartedFrame", {"append_to_context": False}]
NOTE = message("developer", "Backend: Done.")
QUIET_NOTE = message("developer", "Backend (thinking): ...")
FRESH = message("developer", "Fresh start.")
MARK = "√"


def user_tests():
    say = lambda words: [(10, "head", VAD_ON), (10, "head", heard(words)), (10, "head", VAD_OFF)]
    scenario("llm_run", SPEECH, (1, "head", RUN))
    for run in ({}, {"run_llm": True}):
        scenario(f"llm_messages_append {run}", SPEECH, (1, "head", append(message("user", "Hi there!"), **run)))
        scenario(f"llm_messages_update {run}", SPEECH, (1, "head", update(message("user", "Hi there!"), **run)))
        talk = {"messages": [message("user", "Hello"), message("assistant", "Hi there!"), message("user", "How are you?")]}
        scenario(f"llm_messages_transform {run}", {**SPEECH, **talk}, (1, "head", transform("drop_role", "assistant", **run)))
    scenario("llm_messages_update_cancels_the_calls_it_removes", SPEECH,
             (1, "down", begun("1"), begun("2", sync=False), begun("3"), result("3", "done", run_llm=False)),
             (10, "head", update()))
    scenario("llm_messages_update_does_not_inject_turn_completion_into_context", FILTERED,
             (1, "head", update(message("system", "You are a helpful assistant."), message("user", "Hello!"))))
    scenario("default_user_turn_strategies", SPEECH, *say("Hello!"))
    scenario("service_requested_turn_strategies_applied", {}, (1, "up", metadata("cascade", "external")),
             (10, "head", heard("Hello")), (10, "head", USER_ON))
    scenario("user_strategies_override_service_request", SPEECH, (1, "up", metadata("cascade", "external")), *say("Hello"))
    again = [*say("Hi"), (200, "head", VAD_ON)]
    scenario("new_speech_interrupts_the_turns_answer", FILTERED, *again)
    quiet = {**FILTERED, "start": "vad:q"}
    scenario("a_turn_that_does_not_interrupt_only_cancels_its_answer", quiet, *again)
    scenario("speech_without_words_recovers_the_voided_answer", {**FILTERED, "empty": {}}, *again, (10, "head", VAD_OFF))
    scenario("speech_without_words_leaves_the_voided_answer_without_recovery", FILTERED, *again, (10, "head", VAD_OFF))
    scenario("session_end_does_not_recover_the_voided_answer", {**FILTERED, "empty": {}}, *again, (10, "head", OVER))
    scenario("speech_without_words_does_not_run_an_answer_it_did_not_interrupt", {**quiet, "empty": {}}, *again,
             (10, "head", VAD_OFF))
    scenario("speaking_again_before_the_answer_started_interrupts_nothing", FILTERED, *say("Hi"), (10, "head", VAD_ON))
    scenario("proposed_frames_produce_turn_frames_and_interruption", PROPOSED, (1, "head", PROPOSE_ON),
             (10, "head", heard("Hello!")), (10, "head", PROPOSE_OFF))
    held = {**PROPOSED, "stop": "ext:60.0:w", "stop_timeout": 90.0}
    scenario("a_start_proposed_while_the_stop_awaits_its_transcript_extends_the_turn", held,
             (1, "head", PROPOSE_ON), (10, "head", interim("I'd like to book a")), (10, "head", PROPOSE_OFF),
             (10, "head", heard("I'd like to book a")), (10, "head", PROPOSE_ON), (10, "head", interim("table for")),
             (10, "head", heard("table for two")), (10, "head", PROPOSE_OFF))
    scenario("proposed_frames_go_unresolved_while_the_user_is_muted", {**PROPOSED, "mutes": ["first"]},
             (1, "tail", BOT_ON), (10, "head", PROPOSE_ON), (10, "head", heard("Hello!")), (10, "head", PROPOSE_OFF))
    scenario("real_turn_frames_are_adopted_without_re_emission", PROPOSED, (1, "head", USER_ON),
             (10, "head", heard("Hello!")), (10, "head", USER_OFF))
    scenario("pinned_non_external_strategies_ignore_proposals", {**SPEECH, "start": "vad"}, (1, "head", PROPOSE_ON),
             (10, "head", VAD_ON), (10, "head", heard("Hello!")), (10, "head", PROPOSE_OFF), (10, "head", VAD_OFF))
    scenario("user_turn_stop_timeout_no_transcription", SPEECH, (1, "head", VAD_ON), (10, "head", VAD_OFF))
    scenario("user_mute_strategies", {**SPEECH, "mutes": ["first", "call"]}, (1, "tail", BOT_ON), *say("Hello!"),
             (10, "tail", BOT_OFF), (10, "up", announced(["fn_1", "1"])), *say("Hello!"), (10, "up", result("1", {}, "fn_1")))
    scenario("pending_transcription_emitted_on_end_frame", SPEECH, (1, "head", VAD_ON), (10, "head", heard("Hello!")),
             (10, "head", OVER))
    scenario("start_frame_before_mute_event", {**SPEECH, "mutes": ["until"]}, (1, "head", ["STTMetadataFrame", {
        "service_name": "stt", "ttfs_p99_latency": 0.1}]))
    scenario("interim_transcription_not_pushed_downstream", SPEECH, (1, "head", interim("Hel"), interim("Hello")))
    scenario("translation_not_pushed_downstream", SPEECH, (1, "head", [
        "TranslationFrame", {"text": "Hola!", "user_id": "", "timestamp": "now", "language": tagged(
            "pipecat.transcriptions.language.Language", "ES")}]))
    scenario("multiple_inferences_in_one_turn_preserve_aggregation", FILTERED, *say("I'm thinking"),
             (200, "head", VAD_ON), (10, "head", heard("about pizza")), (10, "head", VAD_OFF),
             (200, "up", ["UserTurnInferenceCompletedFrame", {}]))
    mhm = ["UserBackchannelFrame", {"text": "mhm", "user_id": "user", "timestamp": "now"}]
    scenario("user_backchannel", SPEECH, (1, "head", mhm))
    scenario("user_backchannel_is_suppressed_while_the_user_is_muted", {**SPEECH, "mutes": ["first"]},
             (1, "tail", BOT_ON), (10, "head", mhm))


def assistant_tests():
    def one(name, *steps):
        scenario(name, SPEECH, *steps)

    one("empty", (1, "down", START, END))
    one("simple", (1, "down", START, text("Hello from Pipecat!"), END))
    one("multiple", (1, "down", START, text("Hello "), text("from "), text("Pipecat!"), END))
    one("multiple_text_with_spaces", (1, "down", START, *map(spaced, ["Hello ", "Pipecat. ", "How are ", "you?"]), END))
    one("multiple_text_stripped", (1, "down", START, *[spaced(t, False) for t in ["Hello", "Pipecat.", "How are", "you?"]], END))
    one("multiple_text_mixed_spaces", (
        1, "down", START, spaced("Hello "), spaced("Pipecat. "), spaced("Here's some"), spaced(" code:"),
        spaced("```python\nprint('Hello, World!')\n```", False),
        spaced("```javascript\nconsole.log('Hello, World!');\n```", False), spaced(" And some more: "),
        spaced("```html\n<div>Hello, World!</div>\n```", False), spaced("Hope that "), spaced("helps!"), END))
    one("multiple_responses_interruption", (1, "down", START, spaced("Hello "), spaced("Pipecat."), END),
        (150, "down", INTERRUPT), (10, "down", START, spaced("How are "), spaced("you?"), END))
    one("interruption", (1, "down", START, text("Hello ")), (10, "down", INTERRUPT),
        (10, "down", START, text("Hello "), text("there!"), END))
    words = lambda *said: [tts(w) for w in said]
    one("interruption_keeps_overtaken_text_in_the_interrupted_turn", (1, "down", START, *words("The", "pool", "opens")),
        (10, "down", *words("at", "six"), INTERRUPT), (10, "down", START, *words("We", "close", "at", "nine."), END))
    one("interruption_drops_the_push_waiting_for_the_bot_to_stop", (1, "tail", BOT_ON), (10, "down", START, tts("Checking")),
        (10, "down", append(NOTE, run_llm=True)), (10, "down", INTERRUPT), (10, "tail", BOT_OFF))
    one("a_result_held_for_the_bot_survives_the_reply_closing_first", (1, "tail", BOT_ON),
        (10, "down", START, tts("Let me check on that.", "sentence"), begun("1"), result("1", {"answer": 42}), END),
        (10, "tail", BOT_OFF))
    one("an_append_held_for_the_bot_survives_a_spoken_turn_closing_first", (1, "tail", BOT_ON),
        (10, "down", TTS_ON, tts("One moment.", "sentence"), append(NOTE, run_llm=True), COMMIT), (10, "tail", BOT_OFF))
    one("a_response_started_elsewhere_settles_a_held_result", (1, "tail", BOT_ON),
        (10, "down", START, tts("Let me check.", "sentence"), begun("1", sync=False), result("1", {"answer": 42})),
        (10, "head", USER_ON), (10, "down", END), (10, "tail", BOT_OFF), (10, "head", USER_OFF), (10, "tail", BOT_ON),
        (10, "down", START, tts("The answer is 42.", "sentence"), END), (10, "tail", BOT_OFF))
    one("a_turn_closing_with_nothing_held_runs_no_llm", (1, "tail", BOT_ON),
        (10, "down", START, tts("Have a great day.", "sentence"), END), (10, "tail", BOT_OFF))
    one("interruption_with_no_open_turn_writes_nothing", (1, "down", START, text("Hello there!"), END), (10, "down", INTERRUPT))

    place = {"location": "Los Angeles"}
    one("function_call", (1, "down", begun("1", "get_weather", arguments=place)),
        (10, "down", result("1", {"conditions": "Sunny"}, "get_weather")))
    one("function_call_result_for_another_function_is_ignored", (1, "down", begun("1", "verify_identity")),
        (10, "down", result("1", {"verified": True}, "get_location"), result("1", {"verified": False}, "verify_identity")))
    for value in ({}, [], 0, False, "", None):
        one(f"function_call_falsy_result_runs_llm {value!r}", (1, "down", begun("1"), result("1", value)))
    one("function_call_cancel", (1, "down", begun("1", arguments=place)), (10, "down", cancel("1")))
    settled = result("1", {"answer": 42}, run_llm=False)
    one("fast_async_function_call_settles_in_place", (1, "down", begun("1", sync=False), settled))
    one("parallel_fast_async_function_calls_settle_in_place", (
        1, "down", begun("1", sync=False, group="batch"), begun("2", sync=False, group="batch"),
        result("1", {"answer": "1"}, run_llm=False), result("2", {"answer": "2"}, run_llm=False)))
    one("result_during_model_response_settles_in_place", (1, "down", begun("1", sync=False), START, settled, END))
    one("async_function_call_after_spoken_filler_settles_in_place", (
        1, "down", begun("1", sync=False), TTS_ON, tts("Let me check on that.", "sentence"), COMMIT, settled))
    one("async_function_call_after_user_message_is_deferred", (
        1, "down", begun("1", sync=False), append(message("user", "Any news?")), settled))
    one("async_function_call_after_model_response_settles_in_place", (
        1, "down", begun("1", sync=False), START, text("Still looking."), END, settled))
    one("async_function_call_after_developer_message_is_deferred", (
        1, "down", begun("1", sync=False), append(message("developer", "Now help with billing.")), settled))
    one("context_update_cancels_the_calls_it_removes", (1, "down", begun("1", "get_weather"), begun("2", sync=False)),
        (10, "down", update(FRESH)), (10, "down", result("1", {"sky": "clear"}, "get_weather"), result("2", {"answer": 42})))
    one("cancel_of_a_removed_call_leaves_the_context_alone", (1, "down", begun("1", sync=False)), (10, "down", update(FRESH)),
        (10, "down", cancel("1")))
    # Each call is an assistant message and a tool message, so this drops the first call's.
    pair = (1, "down", begun("1", group="group-1"), begun("2", group="group-1"))
    dropped = (10, "down", transform("keep_last", 2), result("2", {"answer": 42}))
    one("a_removed_call_does_not_hold_its_group_until_its_cancel", pair, dropped, (10, "down", cancel("1")))
    one("a_removed_call_does_not_hold_its_group_until_its_result", pair, dropped, (10, "down", result("1", {"answer": 1})))
    one("result_of_a_removed_call_releases_the_run_the_edit_asked_for", (1, "down", begun("1", sync=False)),
        (10, "down", update(message("user", "Fresh start."), run_llm=True), result("1", {"answer": 42})))
    one("context_edit_keeping_a_call_leaves_it_running", (1, "down", begun("1"), transform("keep"), settled))
    one("intermediate_update_keeps_the_call_deferred", (
        1, "down", begun("1", sync=False), result("1", {"progress": "halfway"}, final=False, run_llm=False), settled))
    one("async_function_call_cancel", (1, "down", begun("1", sync=False, arguments=place)), (10, "down", cancel("1")))
    one("run_survives_a_later_result_that_does_not_ask_to_run", (
        1, "down", begun("1", sync=False), result("1", {"progress": "on it"}, final=False, asks=True),
        result("1", {"progress": "still on it"}, final=False, asks=False)))
    for edit in (append(NOTE, run_llm=True), update(run_llm=True), transform("keep", run_llm=True)):
        one(f"an_edit_asking_to_run_waits_for_the_bot_to_stop_speaking {edit[0]}", (1, "tail", BOT_ON), (10, "down", edit),
            (10, "tail", BOT_OFF))
    one("updates_queued_together_run_inference_once", (
        1, "down", update(run_llm=True), transform("keep", run_llm=True), transform("keep")))
    asks = [(1, "head", USER_ON), (10, "down", append(NOTE, run_llm=True)), (10, "head", USER_OFF)]
    one("an_append_asking_to_run_while_the_user_speaks_is_settled_by_the_turns_run", *asks, (10, "down", START, END),
        (10, "down", append(QUIET_NOTE, run_llm=False)))
    one("an_append_owed_through_an_empty_user_turn_is_pushed_on_the_next_arrival", *asks,
        (10, "down", append(QUIET_NOTE, run_llm=False)))
    one("appends_queued_together_run_inference_once", (
        1, "down", append(message("developer", "One."), run_llm=True), append(message("developer", "Two."), run_llm=True),
        append(QUIET_NOTE, run_llm=False)))
    one("function_call_cancel_run_llm", (1, "down", begun("1", sync=False)), (10, "down", cancel("1", run_llm=True)))
    one("function_call_cancel_run_llm_while_user_speaking", (1, "down", begun("1", sync=False)), (10, "head", USER_ON),
        (10, "down", cancel("1", run_llm=True)), (10, "head", USER_OFF))

    weather, food = ("1", "get_weather"), ("2", "get_restaurant")
    both = announced(["get_weather", "1"], ["get_restaurant", "2"])
    group = {"group": "group-1"}
    sunny, pasta = result("1", {"conditions": "Sunny"}, "get_weather"), result("2", {"name": "Pasta Place"}, "get_restaurant")
    one("function_call_cancel_run_llm_waits_for_group", (1, "down", begun(*weather, sync=False, **group), begun(*food, **group)),
        (10, "down", cancel(*weather, run_llm=True)), (10, "down", pasta))
    one("function_call_result_waits_for_announced_sibling", (1, "down", both), (10, "down", begun(*weather, **group), sunny),
        (10, "down", begun(*food, **group), pasta))
    one("function_call_cancel_waits_for_announced_sibling", (1, "down", both), (10, "down", begun(*weather, **group)),
        (10, "down", cancel(*weather, run_llm=True)), (10, "down", begun(*food, **group), pasta))
    one("function_call_cancel_overtaking_in_progress_settles_when_it_lands", (1, "down", both), (10, "down", cancel(*weather)),
        (10, "down", begun(*weather, **group), begun(*food, **group), pasta))
    overtaken = [(1, "down", both), (10, "down", begun(*weather, **group), sunny), (10, "down", cancel(*food, run_llm=True))]
    one("cancel_overtaking_in_progress_holds_the_group_until_it_lands", *overtaken)
    one("last_sibling_cancelled_before_in_progress_runs_inference", *overtaken, (10, "down", begun(*food, **group)))
    one("ungrouped_function_call_results_run_inference_each", (1, "down", announced(["get_weather", "1"], ["get_restaurant", "2"], group=None)),
        (10, "down", begun(*weather), sunny), (10, "down", begun(*food), pasta))

    one("thought", (1, "down", START, ["LLMThoughtStartFrame", {}], ["LLMThoughtTextFrame", {"text": "I'm thinking!"}],
                    ["LLMThoughtEndFrame", {}], END))
    one("backchannel", (1, "down", tts("Mm-hmm.", "backchannel", append_to_context=False),
                        ["AggregatedTextFrame", {"text": "Sounds fun.", "text_type": "sentence", "will_be_spoken": True,
                                                  "append_to_context": False}]))
    one("pending_text_emitted_on_end_frame", (1, "down", START, text("Hello from Pipecat!")), (10, "down", OVER))
    words = [tts("Hello,"), tts("how"), tts("can I help?")]
    one("tts_speak_fires_turn_started_and_stopped", (1, "down", TTS_ON, *words, COMMIT))
    one("tts_speak_interruption_records_partial_text", (1, "down", TTS_ON, tts("Let me"), tts("check on")), (10, "down", INTERRUPT))
    one("tts_started_append_to_context_false_does_not_open_turn", (
        1, "down", TTS_OFF_RECORD, tts("off the record", append_to_context=False)), (10, "down", INTERRUPT))
    one("tts_started_does_not_double_open_during_llm_response", (1, "down", START, TTS_ON, tts("Hello!"), END))
    one("push_aggregation_does_not_double_fire_in_llm_response", (1, "down", START, text("Hello!"), COMMIT, END))
    mark = lambda m, now: ["LLMMarkerFrame", {"marker": m, "append_to_context_immediately": now}]
    one("a_silent_reply_records_nothing", (1, "down", START, mark(MARK, False), [
        "LLMMarkerResponseFrame", {"raw": f"{MARK} ∅", "marker": "∅", "kind": "silent", "markers": ["∅"]}], END))
    one("turn_completion_markers_stripped_from_transcript", (1, "down", START, mark(MARK, False), text("Hello from Pipecat!"), END),
        (10, "down", START, mark("○", True), END))
    one("marker_characters_kept_without_marker_frames", (1, "down", START, text("○ Option A ● Option B"), END))
    one("llm_run upstream", (1, "tail", RUN))


def tool_change_tests():
    tools = lambda *names: ["tools", {"names": list(names)}]
    for name, steps in {
        "no_prior_tools": [tools("a")],
        "tools_removed": [tools("a", "b"), tools("a")],
        "tools_added_and_removed": [tools("a", "b"), tools("b", "c")],
        "unchanged_tools": [tools("a"), tools("a")],
        "tools_cleared": [tools("a", "b"), tools()],
    }.items():
        scenario(f"tool_change_messages {name}", {**SPEECH, "announce": True},
                 *[(10 * (i + 1), "head", s) for i, s in enumerate(steps)])
    scenario("tool_change_messages off", SPEECH, (1, "head", tools("a")))
    # Set from between the halves: only the assistant's half announces it.
    scenario("tool_change_messages both halves", {**SPEECH, "announce": True}, (1, "down", tools("a")), (10, "head", tools("a", "b")))


def realtime_tests():
    on, auto, off = ({**SPEECH, "realtime": r} for r in (True, None, False))
    reply = [START, text("Hi "), text("there!"), END]
    scenario("trailing_write_user_then_assistant_then_user", on, (1, "up", heard("Hello!")), (10, "down", *reply),
             (10, "up", heard("How are you?")), (10, "head", OVER))
    question = message("user", "What's the capital of France?")
    scenario("an_appended_message_is_added_once_and_the_assistant_asks_to_run", on, (1, "head", append(question, run_llm=True)))
    scenario("an_update_and_a_transform_go_on_to_the_service", {**on, "messages": [message("user", "Hello.")]},
             (1, "head", update(run_llm=True), transform("keep_last", 0, run_llm=True)))
    for edit in (append(FRESH), update(FRESH), transform("replace", [FRESH])):
        scenario(f"an_edit_on_its_way_to_the_assistant_aggregator_survives_an_interruption {edit[0]}", on,
                 (1, "down", edit, INTERRUPT))
    for item in (True, False):
        with_item = lambda i: {"llm_provider_item_id": i} if item else {}
        scenario(f"each_half_tells_a_realtime_service_the_provider_items_of_a_message_it_writes {item}", on,
                 (1, "up", heard("What's the", **with_item("item_A")), heard("weather?", **with_item("item_B"))),
                 (10, "down", START, tts("It's sunny.", "sentence", **with_item("item_C")), END))
    for config in (auto, on, off):
        scenario(f"a_realtime_service_is_sent_the_context_each_time_it_announces_itself {config['realtime']}", config,
                 (1, "up", metadata("realtime")), (10, "up", metadata("realtime")))
    for kind in ("audio_input", "cascade"):
        scenario(f"only_a_service_that_keeps_its_own_conversation_is_sent_the_context {kind}", auto, (1, "up", metadata(kind)))
    scenario("audio_input_metadata_turns_on_late_transcript_handling_alone", {"realtime": None},
             (1, "up", metadata("audio_input", "external")), (10, "up", heard("Hello")), (10, "head", append(NOTE)))
    scenario("an_audio_input_service_gets_the_user_message_when_its_response_starts", auto,
             (1, "up", metadata("audio_input")), (10, "up", heard("Hello!")), (10, "down", *reply))
    scenario("an_audio_input_service_has_its_context_edits_applied_at_once", {**auto, "messages": [message("user", "Hello.")]},
             (1, "up", metadata("audio_input")),
             (10, "head", update(FRESH), transform("keep"), append(message("user", "Hi."), run_llm=True)))
    scenario("interruption_writes_assistant_immediately", on, (1, "up", heard("Hi!")), (10, "down", START, text("Hello ")),
             (10, "head", INTERRUPT))
    scenario("user_turn_stopped_in_realtime_mode_has_none_content", on, (1, "head", VAD_ON), (10, "up", heard("hey")),
             (10, "head", VAD_OFF))
    scenario("realtime_metadata_auto_enables_mode_when_unset", auto, (1, "up", metadata("realtime")), (10, "up", heard("Hello!")),
             (10, "down", *reply))
    scenario("external_recommendation_applies_with_realtime_mode_disabled", {"realtime": False},
             (1, "up", metadata("realtime", "external")), (10, "head", USER_ON), (10, "head", USER_OFF))
    scenario("realtime_metadata_reapplies_mutation_on_rebroadcast", {"realtime": True},
             (1, "up", metadata("realtime", "external")), (10, "up", metadata("realtime", "external")), (10, "head", USER_ON),
             (10, "head", USER_OFF))


def empty_turn_tests():
    config = {**SPEECH, "empty": {"interrupted_prompt": "You were interrupted."}}
    idle_prompt = {**SPEECH, "empty": {"interrupted_prompt": "You were interrupted.", "idle_prompt": "The user made a sound."}}
    speaking = [(10, "head", RUN), (10, "tail", BOT_ON)]
    idle = [(10, "tail", BOT_ON), (10, "tail", BOT_OFF)]
    nothing = [(10, "head", VAD_ON), (10, "head", VAD_OFF)]
    said = lambda words: [(400, "head", VAD_ON), (10, "head", heard(words)), (10, "head", VAD_OFF)]
    later = [(400, *nothing[0][1:]), nothing[1]]
    scenario("interrupted_bot", config, *speaking, *nothing)
    scenario("interrupted_pending_response", config, (10, "head", RUN), *nothing)
    scenario("before_the_bot_first_speaks", config, *nothing)
    scenario("idle_ignored_by_default", config, *idle, *nothing)
    scenario("idle_prompt", idle_prompt, *idle, *nothing)
    scenario("idle_after_response_finished", idle_prompt, *speaking, (10, "up", END), (10, "tail", BOT_OFF), *nothing)
    scenario("enabled_by_default", {**SPEECH, "empty": {}}, *speaking, *nothing)
    scenario("disabled", SPEECH, *speaking, *nothing)
    scenario("transcribed_turn_not_recovered", config, *speaking, *said("Hello!"))
    scenario("consecutive_recoveries_are_bounded", config, *speaking, *nothing, *later, *said("Sorry, what?"), *later)
    scenario("function_call_in_progress_not_recovered", config, (10, "head", RUN), *idle, (10, "up", announced(["get_weather", "1"])),
             *nothing)
    timer = {**SPEECH, "idle": 0.2101}
    scenario("idle_timer_rearmed_after_empty_turn", timer, *speaking, (10, "head", VAD_ON), (10, "tail", BOT_OFF), (10, "head", VAD_OFF))
    scenario("idle_timer_not_rearmed_after_recovery", {**timer, "empty": {}}, *speaking, *nothing)
    for kind in ("realtime", "cascade"):
        scenario(f"recovery with a {kind} service", {**SPEECH, "empty": {}, "realtime": None}, (1, "up", metadata(kind)), *speaking, *nothing)
    scenario("disabled_in_explicit_realtime_mode", {**SPEECH, "empty": {}, "realtime": True}, *speaking, *nothing)


def untested():
    """Frames that come at once, pauses, and frames of rarer classes."""
    vision = ["VisionFullResponseStartFrame", {}], ["VisionTextFrame", {"text": "A cat."}], ["VisionFullResponseEndFrame", {}]
    scenario("a_vision_reply_is_an_assistant_turn", SPEECH, (10, "down", *vision))
    scenario("a_vision_reply_starts_a_summary", {**SPEECH, "summarize_at": 1, "messages": [NOTE]}, (10, "down", *vision))

    joined = {"start": "vad", "stop": "speech:0.3:n", "extends": "stop", "stop_timeout": 2.4003}
    scenario("strategies_joined_by_a_services_in_mid_turn_know_the_user_is_speaking", joined, (10, "head", VAD_ON),
             (20, "head", heard("Well,")), (20, "head", ["stt", {"strategies": "external"}]), (20, "head", heard("hello.")),
             (20, "head", PROPOSE_OFF), (700, "head", VAD_OFF))
    joined = {"start": "min:3:i", "stop": "speech:0.3:n", "extends": "start,stop", "stop_timeout": 2.4003, "proposes": True}
    scenario("joined_start_strategies_keep_their_state", joined, (10, "tail", BOT_ON), (20, "head", heard("one two")),
             (20, "head", ["stt", {"strategies": "quiet"}]), (20, "head", heard("three")), (20, "head", heard("one two three")))

    paused, resumed = ["pause", {"on": True}], ["pause", {"on": False}]
    scenario("an_interruption_ends_a_pause", SPEECH, (10, "down", START, text("Hi")), (10, "down", paused),
             (10, "down", text(" there"), END), (10, "down", INTERRUPT), (10, "down", START, text("Yes?"), END))
    scenario("a_pause_ends", SPEECH, (10, "down", START, text("Hi")), (10, "down", paused), (10, "down", text(" there"), END),
             (10, "down", resumed))
    scenario("what_comes_with_an_interruption_of_a_pause_is_kept", SPEECH, (10, "down", START, text("Hi"), paused),
             (10, "down", text(" lost")), (10, "down", text(" kept"), INTERRUPT))
    scenario("a_result_waits_out_a_pause", SPEECH, (10, "down", begun("1")), (10, "down", paused),
             (10, "down", append(NOTE), result("1", "ok")), (10, "down", INTERRUPT), (10, "down", append(NOTE, run_llm=True)))

    image = {"image": {"__type__": "bytes", "__data__": "YWJj"}, "size": {"__type__": "tuple", "__data__": [1, 1]}, "format": None}
    scenario("an_image_without_a_format_is_an_error", SPEECH, (10, "down", ["AssistantImageRawFrame", image]), (10, "down", RUN))

    bursts = {
        "speech_and_words": [VAD_ON, heard("Hello,"), heard("you."), VAD_OFF], "words_and_words": [heard("Hello,"), heard("you.")],
        "words_and_speech": [heard("Hello."), VAD_ON, VAD_OFF], "words_and_an_interruption": [heard("Hello."), INTERRUPT],
        "edits_around_an_interruption": [append(NOTE), append(FRESH), INTERRUPT, append(QUIET_NOTE)],
        "words_and_an_edit": [heard("Hello."), append(NOTE, run_llm=True)],
    }
    for name, frames in bursts.items():
        scenario(f"{name}_at_once", {**SPEECH, "empty": {}}, (10, "head", *frames), (1500, "head", OVER))
    typed = ["TextFrame", {"text": "typed"}]
    scenario("words_on_their_way_with_an_interruption_join_the_interrupted_turn", SPEECH, (10, "down", START, text("Sure")),
             (10, "head", typed, typed, INTERRUPT))
    scenario("words_ahead_of_a_transcription_that_interrupts_join_the_interrupted_turn", {**SPEECH, "empty": {}},
             (10, "down", START, text("Sure")), (10, "head", typed, heard("Hi.")))
    scenario("a_whole_turn_at_once", PROPOSED, (10, "head", PROPOSE_ON, heard("Hello."), PROPOSE_OFF), (1500, "head", OVER))
    scenario("a_whole_turn_at_once_from_the_llm", {**PROPOSED, "realtime": False},
             (10, "up", PROPOSE_ON, PROPOSE_OFF, heard("Hello.")), (1500, "head", OVER))


def main():
    for tests in (user_tests, assistant_tests, tool_change_tests, realtime_tests, empty_turn_tests, untested):
        tests()
    for name, config, steps in SCENARIOS:
        given = {"name": name, **config}
        print("\n".join(run_virtual(lambda loop: run_case(loop, given, steps, tail_s=8))))
    if ERRORS:
        print("".join(ERRORS), file=sys.stderr)


if __name__ == "__main__":
    main()
