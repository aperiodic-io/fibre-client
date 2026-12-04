"""The SDK's source distribution: what `pip install precog` builds from where no wheel fits."""
import glob
import importlib.util
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

HERE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


@unittest.skipUnless(importlib.util.find_spec("build") and shutil.which("cargo"), "needs `build` and cargo")
class Sdist(unittest.TestCase):
    # Why: a platform with no wheel installs from the sdist, away from the repository. It must
    # carry the codec's source and build the wheel, library and all, from that alone: it
    # named ../codec/Cargo.toml, which is not in it, and no sdist built.
    def test_the_sdist_builds_a_wheel_that_encodes_away_from_the_repository(self):
        out = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, out)
        subprocess.run([sys.executable, "-m", "build", "--sdist", "--outdir", out, HERE], check=True)
        with tarfile.open(glob.glob(os.path.join(out, "*.tar.gz"))[0]) as t:
            t.extractall(out, filter="data")
        src = glob.glob(os.path.join(out, "precog-*/"))[0]
        # (an index shows the package's README as its page: an sdist without one says nothing)
        self.assertIn("Content-Type: text/markdown", open(os.path.join(src, "PKG-INFO")).read())
        # (as CI's runners: a rustup home with no default toolchain, and none named in the
        # environment; the repository's rust-toolchain.toml is out of reach of the sdist)
        # and CI's RUSTFLAGS, which make the crates' lints errors
        env = {k: v for k, v in os.environ.items() if k not in ("RUSTUP_TOOLCHAIN", "CARGO")}
        env["RUSTFLAGS"] = "-D warnings"
        home = subprocess.run(["rustup", "show", "home"], capture_output=True, text=True).stdout.strip()
        if home:
            bare = os.path.join(out, "rustup")
            os.makedirs(bare)
            for name in os.listdir(home):
                if name != "settings.toml":
                    os.symlink(os.path.join(home, name), os.path.join(bare, name))
            open(os.path.join(bare, "settings.toml"), "w").write('version = "12"\n')
            env["RUSTUP_HOME"] = bare
        subprocess.run([sys.executable, "-m", "build", "--wheel", "--outdir", out, src], check=True,
                       env=dict(env, CARGO_TARGET_DIR=os.path.join(out, "target")))
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--no-deps", "--target",
                        os.path.join(out, "site"), glob.glob(os.path.join(out, "*.whl"))[0]], check=True)
        env = {k: v for k, v in os.environ.items() if k != "PRECOG_CODEC"} | {"PYTHONPATH": os.path.join(out, "site")}
        run = "import precog_codec as c; assert c.Encoder().encode(0, b'x'); assert 'site' in c.__file__"
        subprocess.run([sys.executable, "-c", run], check=True, cwd=out, env=env)


def _has(module):
    try:
        return importlib.util.find_spec(module) is not None
    except ModuleNotFoundError:  # (a submodule's spec imports its parent: no setuptools at all)
        return False


@unittest.skipUnless(_has("setuptools.command.bdist_wheel"), "needs setuptools 70.1")
class Standalone(unittest.TestCase):
    # Why: the sdist's Cargo.toml files must stand alone. Only the package's own fields come
    # from the workspace; a dependency written `dep.workspace = true` is not a package field,
    # and taking it for one failed the sdist (a KeyError on the dependency's name).
    def test_only_the_package_s_fields_are_written_in(self):
        import unittest.mock
        spec = importlib.util.spec_from_file_location("precog_setup", os.path.join(HERE, "setup.py"))
        setup = importlib.util.module_from_spec(spec)
        with unittest.mock.patch("setuptools.setup"):
            spec.loader.exec_module(setup)
        toml = '[package]\nversion.workspace = true\n\n[dependencies]\nanyhow.workspace = true\n\n[lints]\nworkspace = true\n'
        self.assertEqual(setup.standalone(toml, {"version": "1.2.3"}),
                         '[package]\nversion = "1.2.3"\n\n[dependencies]\nanyhow.workspace = true\n\n')
        # (the workspace's lint tables in place of `workspace = true`: its check-cfg goes with it)
        lints = '[lints.rust]\nunexpected_cfgs = { level = "warn", check-cfg = ["cfg(kani)"] }\n'
        self.assertTrue(setup.standalone(toml, {"version": "1.2.3"}, lints).endswith("\n\n" + lints))


if __name__ == "__main__":
    unittest.main()
