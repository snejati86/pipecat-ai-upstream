"""The frame classes that upstream defines outside `pipecat.frames.frames` and that this port has too, in the order of
`pipecat/frames.blood`. Their order within a module is upstream's.
"""

from pipecat.flows.actions import ActionFinishedFrame, FunctionActionFrame
from pipecat.processors.frameworks.rtvi import frames as rtvi
from pipecat.services.google.frames import LLMSearchResponseFrame

EXTERNAL = [
    rtvi.RTVIClientMessageFrame,
    rtvi.RTVIServerMessageFrame,
    rtvi.RTVIFlowNodeEnteredFrame,
    rtvi.RTVIServerResponseFrame,
    rtvi.RTVIConfigureObserverFrame,
    rtvi.RTVISendTextFrame,
    rtvi.RTVIUICommandFrame,
    rtvi.RTVIUIJobGroupFrame,
    rtvi.RTVIUIEventFrame,
    rtvi.RTVIUISnapshotFrame,
    rtvi.RTVIUICancelJobGroupFrame,
    LLMSearchResponseFrame,
    FunctionActionFrame,
    ActionFinishedFrame,
]
