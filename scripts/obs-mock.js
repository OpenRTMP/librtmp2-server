// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2027 Alexander Wagner
//
// Minimal obs-websocket v5 mock for noalbs-check.sh: answers the handshake,
// Identify/Reidentify and the OBS requests of NOALBS's switcher, and prints
// "scene <name>" for every scene NOALBS switches to.
const { WebSocketServer } = require("ws");

const port = Number(process.argv[2] || 4455);
const wss = new WebSocketServer({ host: "127.0.0.1", port });
const sceneNames = ["BRB", "LOW", "LIVE"];
const uuid = (name) => `00000000-0000-4000-8000-00000000000${sceneNames.indexOf(name)}`;
let scene = "BRB";
console.log(`obs-mock listening on ${port}`);

wss.on("connection", (ws) => {
  ws.send(JSON.stringify({
    op: 0,
    d: { obsWebSocketVersion: "5.5.0", rpcVersion: 1 },
  }));

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    // Identify (op 1) and Reidentify (op 3) are both answered with Identified
    // (op 2): obws waits for it before it continues.
    if (msg.op === 1 || msg.op === 3) {
      ws.send(JSON.stringify({ op: 2, d: { negotiatedRpcVersion: 1 } }));
      return;
    }

    if (msg.op === 6) {
      const { requestType, requestId } = msg.d;
      console.log(`request ${requestType}`);
      let responseData = {};
      if (requestType === "GetVersion") {
        responseData = {
          obsStudioVersion: "31.0.0",
          obsWebSocketVersion: "5.5.0",
          rpcVersion: 1,
          availableRequests: [],
          supportedImageFormats: ["png"],
          platform: "windows",
          platformDescription: "Windows 10 (10.0)",
        };
      } else if (requestType === "GetSceneList") {
        responseData = {
          currentProgramSceneName: scene,
          currentProgramSceneUuid: uuid(scene),
          currentPreviewSceneName: null,
          currentPreviewSceneUuid: null,
          scenes: sceneNames.map((sceneName, sceneIndex) =>
            ({ sceneName, sceneIndex, sceneUuid: uuid(sceneName) })),
        };
      } else if (requestType === "GetCurrentProgramScene") {
        responseData = {
          currentProgramSceneName: scene,
          currentProgramSceneUuid: uuid(scene),
          sceneName: scene,
          sceneUuid: uuid(scene),
        };
      } else if (requestType === "SetCurrentProgramScene") {
        scene = msg.d.requestData.sceneName;
        console.log(`scene ${scene}`);
        // A request without a result has no responseData at all.
        responseData = undefined;
      } else if (requestType === "GetStudioModeEnabled") {
        responseData = { studioModeEnabled: false };
      } else if (requestType === "GetStreamStatus") {
        responseData = {
          outputActive: true,
          outputReconnecting: false,
          outputTimecode: "00:01:00.000",
          outputDuration: 60000,
          outputCongestion: 0,
          outputBytes: 1000000,
          outputSkippedFrames: 0,
          outputTotalFrames: 1800,
        };
      }
      ws.send(JSON.stringify({
        op: 7,
        d: { requestType, requestId, requestStatus: { result: true, code: 100 }, responseData },
      }));
    }
  });
});
