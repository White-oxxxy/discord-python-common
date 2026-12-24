import os
import subprocess
import sys
from pathlib import Path


def test_install_wheel_without_runtime_dependencies(tmp_path: Path) -> None:
    artifact = os.getenv("COMMON_WHEEL")
    if artifact:
        wheel = Path(artifact).resolve(strict=True)
    else:
        subprocess.run(
            [
                "uv",
                "build",
                "--wheel",
                "--no-sources",
                "--offline",
                "--out-dir",
                str(tmp_path),
            ],
            check=True,
        )
        (wheel,) = tmp_path.glob("*.whl")

    env = tmp_path / "env"
    subprocess.run(
        ["uv", "venv", "--offline", "--python", sys.executable, str(env)],
        cwd=tmp_path,
        check=True,
    )
    python = env / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--offline",
            "--no-deps",
            "--python",
            str(python),
            str(wheel),
        ],
        cwd=tmp_path,
        check=True,
    )
    subprocess.run(
        [
            str(python),
            "-I",
            "-c",
            """
from importlib.metadata import distribution
from importlib.resources import files
from pathlib import Path
import sys
import discord_python_common
from discord_python_common.kafka import KafkaTopicBinding, KafkaTopology, KafkaTopologyConfig

assert Path(discord_python_common.__file__).is_relative_to(sys.prefix)
assert not distribution("discord-python-common").requires
assert files("discord_python_common").joinpath("py.typed").is_file()
binding = KafkaTopicBinding(
    logical_name="events.v1", physical_name="events.v1.g2", topic_id="fYFXjbGmT32TyW2oM-SmNw"
)
config = KafkaTopologyConfig(cluster_id="cluster", bindings=(binding,))
assert KafkaTopology(config, required={"events.v1"}).by_physical("events.v1.g2") == binding
""",
        ],
        cwd=tmp_path,
        check=True,
    )
