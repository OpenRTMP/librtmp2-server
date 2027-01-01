#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
"""Patch the VRMKit checkout Moblin resolves so it builds with a newer Swift.

Two upstream problems, both in VRMKit at the revision Moblin pins:

1. ``Optional.map`` is ambiguous with SwiftUI's ``Gesture.map`` in
   ``GLTFSceneBuilder.swift``.
2. ``GLTFEntityLoader.defaultShaders`` is main-actor isolated, but it is used as
   a default argument in nonisolated contexts. The test build uses no shaders.

Moblin and VRMKit are pinned, so the exact lines are stable. The script fails
when the ``Optional.map`` line is gone instead of patching blind.

Usage, in the VRMKit checkout: patch-moblin-vrmkit.py
"""

import os
import sys

SKELETON_OLD = [
    "let skeleton = try mesh.skinIndex.map { try skeleton(withSkinIndex: $0) }",
    "let skeleton = try mesh.skinIndex.map { try self.skeleton(withSkinIndex: $0) }",
]
SKELETON_NEW = """let skeleton: MeshResource.Skeleton?
        if let skinIndex = mesh.skinIndex {
            skeleton = try self.skeleton(withSkinIndex: skinIndex)
        } else {
            skeleton = nil
        }"""

SHADERS_OLD = "[any GLTFMaterialShader] = GLTFEntityLoader.defaultShaders"
SHADERS_NEW = "[any GLTFMaterialShader] = []"


def replace(path, pairs):
    """Apply every matching pair; return the number of pairs that matched."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    original = text
    hits = 0
    for old, new in pairs:
        if old in text:
            text = text.replace(old, new)
            hits += 1
    if text != original:
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
    return hits


def main() -> int:
    scene = "Sources/VRMRealityKit/Loading/GLTFSceneBuilder.swift"
    if not os.path.exists(scene):
        print(f"{scene}: not found", file=sys.stderr)
        return 1
    if replace(scene, [(old, SKELETON_NEW) for old in SKELETON_OLD]):
        print(f"{scene}: Optional.map disambiguated")
    else:
        print(f"{scene}: the expected line is gone; update the patch", file=sys.stderr)
        return 1

    shaders = 0
    for dirpath, _, files in os.walk("Sources/VRMRealityKit"):
        for name in files:
            if name.endswith(".swift"):
                shaders += replace(
                    os.path.join(dirpath, name), [(SHADERS_OLD, SHADERS_NEW)]
                )
    print(f"{shaders} file(s): default shaders replaced for the test build")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
