#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
"""Apply the source patches the pinned Moblin needs on the runner's Swift.

Every patch is a literal replacement: the Moblin commit is pinned, so the text
is stable. A patch that no longer matches fails the job instead of being
skipped silently.

Usage: patch-moblin-source.py <Moblin checkout>
       patch-moblin-source.py --self-test
"""

import contextlib
import io
import os
import sys
import tempfile

SCENE_EDITOR = "Moblin/View/ControlBar/QuickButton/SceneEditor/SceneEditorView.swift"
WEBSOCKET = "Moblin/Various/Network/WebSocketClient.swift"
AUDIO_UNIT = "Moblin/Media/HaishinKit/Media/Audio/AudioUnit.swift"

LOGGER = "Moblin/Various/Logger.swift"
MIXER_START = "self.mixer?.setRunning(true)"
MIXER_TIMER = "self.updateMixerTimer()"

PATCHES = [
    # Test build only: Moblin prints its log to stdout, which is lost when
    # Appium launches the app. In the simulator it also goes to a file in the
    # app's container, so a red cell shows why Moblin disconnected.
    (
        LOGGER,
        """        #if DEBUG
        print(message)
        #endif
""",
        """        #if DEBUG
        print(message)
        #endif
        #if targetEnvironment(simulator)
        EasyLogger.simulatorLog?.write(Data((message + "\\n").utf8))
        #endif
""",
    ),
    (
        LOGGER,
        """    private func makeTimestamp() -> String {
""",
        """    #if targetEnvironment(simulator)
    private static let simulatorLog: FileHandle? = {
        let path = NSHomeDirectory() + "/Documents/moblin-ci.log"
        FileManager.default.createFile(atPath: path, contents: nil)
        return FileHandle(forWritingAtPath: path)
    }()
    #endif

    private func makeTimestamp() -> String {
""",
    ),
    # The type checker cannot handle the chained expression in reasonable time.
    (
        SCENE_EDITOR,
        """        return outlines
            .enumerated()
            .map { index, outline in
                (outline, hitRect(outline), labelRows[outline.id]?.row ?? outlines.count - index)
            }
            .filter { $0.1.contains(location) }""",
        """        let labeled: [(WidgetOutline, CGRect, Int)] = outlines
            .enumerated()
            .map { index, outline in
                (outline, hitRect(outline), labelRows[outline.id]?.row ?? outlines.count - index)
            }
        return labeled
            .filter { $0.1.contains(location) }""",
    ),
    # Implicit self inside escaping closures is an error in Swift 6 mode.
    (
        WEBSOCKET,
        "handleStateUpdate(connection, state)",
        "self.handleStateUpdate(connection, state)",
    ),
    (
        WEBSOCKET,
        "handleViabilityUpdate(connection, isViable)",
        "self.handleViabilityUpdate(connection, isViable)",
    ),
    (
        WEBSOCKET,
        "handleMessage(connection, data, context, error)",
        "self.handleMessage(connection, data, context, error)",
    ),
    (
        WEBSOCKET,
        "handleSendError(connection, error)",
        "self.handleSendError(connection, error)",
    ),
    (
        WEBSOCKET,
        "                pongReceived = true",
        "                self.pongReceived = true",
    ),
    # Test build only: the simulator has no camera, so with the default "Back"
    # scene Moblin connects but sends no media. Camera "None" is a buffered
    # source; Moblin's frame timer then encodes black frames, so real video
    # flows. Only the image source changes, not the streaming code under test.
    (
        "Moblin/Various/Settings/Settings.swift",
        """    #else
    var scene = SettingsScene(name: String(localized: "Back"))
    scene.videoSource.cameraPosition = defaultBackCameraPosition""",
        """    #else
    #if targetEnvironment(simulator)
    let simulatorScene = SettingsScene(name: String(localized: "Back"))
    simulatorScene.videoSource.cameraPosition = .none
    database.scenes.append(simulatorScene)
    return
    #endif
    var scene = SettingsScene(name: String(localized: "Back"))
    scene.videoSource.cameraPosition = defaultBackCameraPosition""",
    ),
    # Test build only: the simulator's microphone delivers no samples on the
    # runner, so Moblin never learns an audio format and its MPEG-TS writer
    # (which needs audio and video) sends nothing. Moblin already outputs
    # silence while the microphone is interrupted, but only after a first real
    # sample. In the simulator, seed that path with one silent 48 kHz buffer
    # and start its timer; real microphone samples, if any, still take over.
    (
        AUDIO_UNIT,
        """    func startRunning() {
        session.startRunning()
        processorPipelineQueue.async {
            self.isOutputtingSilence = false
            self.isRunning = true
            self.mixer?.setRunning(true)
        }
    }""",
        """    func startRunning() {
        session.startRunning()
        processorPipelineQueue.async {
            self.isOutputtingSilence = false
            self.isRunning = true
            self.mixer?.setRunning(true)
            #if targetEnvironment(simulator)
            self.startSimulatorSilence()
            #endif
        }
    }

    #if targetEnvironment(simulator)
    private func startSimulatorSilence() {
        guard let format = AVAudioFormat(commonFormat: .pcmFormatInt16, sampleRate: 48000,
                                         channels: 1, interleaved: true),
            let buffer = AVAudioPCMBuffer(pcmFormat: format, frameCapacity: 1024)
        else {
            return
        }
        buffer.frameLength = 1024
        for audioBuffer in UnsafeMutableAudioBufferListPointer(buffer.mutableAudioBufferList) {
            if let data = audioBuffer.mData {
                memset(data, 0, Int(audioBuffer.mDataByteSize))
            }
        }
        let start = currentPresentationTimeStamp()
        guard let sampleBuffer = buffer.makeSampleBuffer(start) else {
            return
        }
        latestBuiltinSampleBuffer = sampleBuffer
        latestBuiltinPresentationTimeStamp = start
        silenceTimer.startPeriodic(interval: 0.1, initial: 0) { [weak self] in
            self?.outputSilenceWhileInterrupted()
        }
    }
    #endif""",
    ),
    # Swift 6 sees Double and CGFloat in one min/max expression.
    (
        "Moblin/VideoEffects/ShapeEffect.swift",
        "max(min(max(borderWidth.rounded(), 1), ((min(size.height, size.width) - 1) / 2).rounded(.down)), 0)",
        "max(min(max(CGFloat(borderWidth).rounded(), 1), ((min(size.height, size.width) - 1) / 2).rounded(.down)), 0)",
    ),
]


def variants(rel: str, old: str, new: str) -> list[tuple[str, str]]:
    """The patch, and for the audio unit its form for the other mixer startup."""
    pairs = [(old, new)]
    if rel == AUDIO_UNIT:
        # Moblin changed its mixer startup from setRunning to updateMixerTimer.
        pairs.append((old.replace(MIXER_START, MIXER_TIMER), new.replace(MIXER_START, MIXER_TIMER)))
    return pairs


def read(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        return f.read()


def write(path: str, text: str) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def main(root: str) -> int:
    for rel, old, new in PATCHES:
        path = os.path.join(root, rel)
        text = read(path) if os.path.exists(path) else ""
        pairs = variants(rel, old, new)
        if any(after in text for _, after in pairs):
            print(f"{path}: already patched, skipped")
            continue
        match = next((pair for pair in pairs if pair[0] in text), None)
        if match is None:
            print(f"{path}: the expected text is gone; update the patch", file=sys.stderr)
            return 1
        write(path, text.replace(*match, 1))
        print(f"{path}: patched")
    return 0


def patch_quietly(root: str) -> dict[str, str]:
    """Patch the tree; returns the patched files."""
    with contextlib.redirect_stdout(io.StringIO()):
        if main(root) != 0:
            raise SystemExit("patch-moblin-source: self-test failed")
    return {rel: read(os.path.join(root, rel)) for rel, _, _ in PATCHES}


def self_test(variant: int) -> None:
    """Every patch is idempotent: a second run leaves the tree unchanged."""
    by_file = {}
    for rel, old, new in PATCHES:
        by_file.setdefault(rel, []).append(variants(rel, old, new)[variant if rel == AUDIO_UNIT else 0][0])
    with tempfile.TemporaryDirectory() as root:
        for rel, olds in by_file.items():
            path = os.path.join(root, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            write(path, "\n".join(olds) + "\n")
        first = patch_quietly(root)
        if patch_quietly(root) != first:
            raise SystemExit("patch-moblin-source: a second run changed the tree")
    if (MIXER_TIMER in first[AUDIO_UNIT]) != bool(variant):
        raise SystemExit("patch-moblin-source: wrong mixer startup")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["--self-test"]:
        self_test(0)
        self_test(1)
        print("patch-moblin-source: self-test passed")
        raise SystemExit(0)
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(main(args[0]))
