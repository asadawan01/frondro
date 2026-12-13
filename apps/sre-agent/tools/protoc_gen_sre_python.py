"""The sre/v1 Python generator as a local protoc plugin (L2-M3-P02).

grpcio-tools ships gRPC's Python generator only inside its bundled compiler, never as a plugin binary,
so buf cannot run it. This plugin reads buf's CodeGeneratorRequest on stdin, runs that compiler over
the request's own descriptors with --python_out and --grpc_python_out, adds the __init__.py markers
protoc never writes, and answers with the files. The compiler is the one uv.lock pins, so every host
generates the same bytes; the host's own protoc is never used.
"""

import sys
import tempfile
from pathlib import Path, PurePosixPath

from google.protobuf import descriptor_pb2
from google.protobuf.compiler import plugin_pb2
from grpc_tools import protoc  # type: ignore[import-untyped]


def generate(request: plugin_pb2.CodeGeneratorRequest) -> plugin_pb2.CodeGeneratorResponse:
    response = plugin_pb2.CodeGeneratorResponse(
        supported_features=plugin_pb2.CodeGeneratorResponse.FEATURE_PROTO3_OPTIONAL
    )
    with tempfile.TemporaryDirectory() as tmp:
        descriptors = Path(tmp) / "request.binpb"
        descriptors.write_bytes(descriptor_pb2.FileDescriptorSet(file=request.proto_file).SerializeToString())
        out = Path(tmp) / "out"
        out.mkdir()
        args = [
            "protoc",
            f"--descriptor_set_in={descriptors}",
            f"--python_out={out}",
            f"--grpc_python_out={out}",
            *request.file_to_generate,
        ]
        if protoc.main(args) != 0:
            response.error = "grpcio-tools' protoc failed on " + ", ".join(request.file_to_generate)
            return response
        files = {p.relative_to(out).as_posix(): p.read_text(encoding="utf-8") for p in out.rglob("*") if p.is_file()}
    for name in list(files):
        for package in PurePosixPath(name).parents:
            if package != PurePosixPath("."):
                files.setdefault(f"{package}/__init__.py", "")
    for name in sorted(files):
        response.file.add(name=name, content=files[name])
    return response


def main() -> int:
    request = plugin_pb2.CodeGeneratorRequest.FromString(sys.stdin.buffer.read())
    sys.stdout.buffer.write(generate(request).SerializeToString())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
