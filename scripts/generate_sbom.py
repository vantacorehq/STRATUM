#!/usr/bin/env python3
"""Emit a deterministic CycloneDX 1.5 SBOM from Cargo metadata and Cargo.lock."""
from __future__ import annotations

import json
import subprocess
import tomllib
from pathlib import Path


def package_ref(package: dict) -> str:
    return f"pkg:cargo/{package['name']}@{package['version']}"


def main() -> None:
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--locked", "--format-version", "1"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    lock = tomllib.loads(Path("Cargo.lock").read_text(encoding="utf-8"))
    checksums = {
        (package["name"], package["version"]): package.get("checksum")
        for package in lock.get("package", [])
    }
    workspace = set(metadata.get("workspace_members", []))
    packages = metadata["packages"]
    root = next(
        package
        for package in packages
        if package["id"] in workspace and package["name"] == "stratum"
    )

    components = []
    for package in packages:
        if package["id"] in workspace:
            continue
        ref = package_ref(package)
        component = {
            "type": "library",
            "name": package["name"],
            "version": package["version"],
            "bom-ref": ref,
            "purl": ref,
        }
        checksum = checksums.get((package["name"], package["version"]))
        if checksum:
            component["hashes"] = [{"alg": "SHA-256", "content": checksum}]
        if package.get("license"):
            component["licenses"] = [{"expression": package["license"]}]
        components.append(component)
    components.sort(key=lambda item: (item["name"], item["version"]))

    refs = {package["id"]: package_ref(package) for package in packages}
    dependencies = []
    for node in metadata.get("resolve", {}).get("nodes", []):
        ref = refs.get(node["id"])
        if ref is None:
            continue
        dependency_refs = []
        for dependency in node.get("deps", []):
            package_id = dependency.get("pkg") if isinstance(dependency, dict) else dependency
            if package_id in refs:
                dependency_refs.append(refs[package_id])
        dependencies.append({"ref": ref, "dependsOn": sorted(set(dependency_refs))})
    dependencies.sort(key=lambda item: item["ref"])

    bom = {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "metadata": {
            "component": {
                "type": "application",
                "name": root["name"],
                "version": root["version"],
                "bom-ref": package_ref(root),
                "purl": package_ref(root),
            }
        },
        "components": components,
        "dependencies": dependencies,
    }
    print(json.dumps(bom, ensure_ascii=False, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
