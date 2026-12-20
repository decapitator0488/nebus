"""Generates ``*_pb2.py`` modules and ``*_pb2.pyi`` type stubs from the contracts.

The generated files are build artifacts and are not committed (see
``.gitignore``). Requires ``grpcio-tools``, which is intentionally absent from
the runtime requirements and installed only in the Docker ``proto-builder``
stage or the development environment.

Usage:
    python -m scripts.generate_proto
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

PROTO_PACKAGE = Path("common_model") / "common_model" / "proto"
PROTO_FILES = ("payments/v1/payments.proto",)


def generate_proto(repo_root: Path | None = None) -> list[Path]:
    """Generates Python modules and type stubs next to the ``.proto`` files."""

    root = (repo_root or Path(__file__).resolve().parents[1]).resolve()
    proto_root = root / PROTO_PACKAGE
    generated: list[Path] = []
    for relative in PROTO_FILES:
        proto_file = proto_root / relative
        if not proto_file.is_file():
            raise FileNotFoundError(f"protobuf contract not found: {proto_file}")
        subprocess.run(
            [
                sys.executable,
                "-m",
                "grpc_tools.protoc",
                f"-I{proto_root}",
                f"--python_out={proto_root}",
                f"--pyi_out={proto_root}",
                str(proto_file),
            ],
            check=True,
            cwd=root,
        )
        generated.append(proto_file.with_name(f"{proto_file.stem}_pb2.py"))
        generated.append(proto_file.with_name(f"{proto_file.stem}_pb2.pyi"))
    return generated


def main() -> None:
    for path in generate_proto():
        print(f"generated {path}")


if __name__ == "__main__":
    main()
