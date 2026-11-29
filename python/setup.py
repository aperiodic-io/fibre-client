"""The SDK's wheel carries the codec (../codec) built for the platform it builds on, beside
precog_codec.py, where precog_codec loads it: a wheel per OS and CPU (results/sdk-codec.md),
tagged py3-none-<platform> (the library is C, not built against Python). CI builds and tests
them with cibuildwheel (pyproject.toml, ci.yml's `wheels`); `pip install clients/python` builds
one here, with cargo. An sdist would lack ../codec: there is none."""
import os
import subprocess
import sys

from setuptools import Distribution, setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py

LIB = {"darwin": "libprecog_codec.dylib", "win32": "precog_codec.dll"}.get(sys.platform, "libprecog_codec.so")
CODEC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "codec", "Cargo.toml")
# the release profile clients/codec/build.sh builds with
PROFILE = {"DEBUG": "0", "STRIP": "true", "LTO": "true", "CODEGEN_UNITS": "1", "PANIC": "abort", "OPT_LEVEL": "3"}


class BuildPy(build_py):
    def run(self):
        super().run()
        target = os.path.abspath(os.path.join(self.build_lib, "..", "codec"))
        env = dict(os.environ, **{f"CARGO_PROFILE_RELEASE_{k}": v for k, v in PROFILE.items()})
        subprocess.run(["cargo", "rustc", "--release", "--manifest-path", CODEC, "--crate-type", "cdylib",
                        "--target-dir", target], env=env, check=True)
        self.copy_file(os.path.join(target, "release", LIB), os.path.join(self.build_lib, LIB))


class Platform(Distribution):
    """Not pure: installed to platlib, in a wheel of the platform"""

    def has_ext_modules(self):
        return True


class Wheel(bdist_wheel):
    def get_tag(self):
        return "py3", "none", super().get_tag()[2]


setup(distclass=Platform, cmdclass={"build_py": BuildPy, "bdist_wheel": Wheel})
