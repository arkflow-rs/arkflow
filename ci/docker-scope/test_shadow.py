"""Offline, real-Git fixtures: python3 -m unittest discover -s ci/docker-scope."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from shadow import decision, docs_path, excluded_context


class ScopeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        previous = os.getcwd()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(os.chdir, previous)
        os.chdir(self.tmp.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "test")
        self.git("config", "user.email", "test@invalid.example")
        self.git("config", "commit.gpgsign", "false")
        self.put(".dockerignore", "/docs\n")
        self.put("docs/docs/old.md", "old")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD")
        self.git("checkout", "-qb", "topic")

    def git(self, *args):
        return subprocess.check_output(("git", *args), stderr=subprocess.DEVNULL, text=True).strip()

    def put(self, path, data="content"):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(data)

    def merged(self, count=1):
        self.git("add", "-A")
        self.git("commit", "-qm", "topic")
        head = self.git("rev-parse", "HEAD")
        self.git("checkout", "-q", "main")
        self.git("merge", "-q", "--no-ff", "topic", "-m", "merge")
        env = dict(GITHUB_EVENT_NAME="pull_request", GITHUB_REPOSITORY="o/r",
                   GITHUB_SHA=self.git("rev-parse", "HEAD"))
        repo = dict(full_name="o/r")
        pr = dict(base=dict(repo=repo.copy(), ref="main", sha=self.base),
                  head=dict(repo=repo.copy(), sha=head), changed_files=count)
        return env, {"pull_request": pr}

    def test_docs_and_generated_indexes(self):
        self.put("docs/docs/old.md", "update")
        self.put("docs/static/search-index.json.gz")
        env, event = self.merged(2)
        self.assertTrue(decision(env, event, False).startswith("docs-only candidate"))
        event["pull_request"]["changed_files"] = 1
        self.assertTrue(decision(env, event, False).startswith("full:"))

    def test_pr_identity_and_unavailable_inputs(self):
        self.put("docs/docs/new.md")
        env, event = self.merged()
        for name in ("push", "workflow_dispatch", "release"):
            self.assertTrue(decision(dict(env, GITHUB_EVENT_NAME=name), event, False).startswith("full:"))
        self.assertTrue(decision(dict(env, GITHUB_SHA=self.base), event, False).startswith("full:"))
        event["pull_request"]["head"]["repo"]["full_name"] = "fork/r"
        self.assertTrue(decision(env, event, False).startswith("full:"))

    def test_mixed_docs_and_rust(self):
        self.put("docs/docs/new.md")
        self.put("crates/engine/src/lib.rs")
        self.assertTrue(decision(*self.merged(2), False).startswith("full:"))

    def test_symlink(self):
        Path("docs/docs/link.md").symlink_to("old.md")
        self.assertTrue(decision(*self.merged(), False).startswith("full:"))

    def test_rename(self):
        Path("docs/docs/old.md").rename("docs/docs/new.md")
        self.assertTrue(decision(*self.merged(), False).startswith("full:"))

    def test_ignore_precedence(self):
        self.put(".dockerignore", "/docs\n!docs/static/\n")
        self.assertFalse(excluded_context())
        self.put(".dockerignore", "/docs\n")
        self.put("docker/Dockerfile.server.dockerignore")
        self.assertFalse(excluded_context())

    def test_allowlist(self):
        for path in (b"docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/operate/test.md",
                     b"docs/static/llms-full.txt", b"docs/static/llms.txt", b"docs/static/search-index.json"):
            self.assertTrue(docs_path(path), path)
        for path in (b"Docs/docs/a.md", b"docs/docs/A.md", b"docs/docs/a\nb.md",
                     b"console/src/app.tsx", b"Cargo.lock", b"rust-toolchain.toml",
                     b"docker/Dockerfile", b".github/workflows/doc-deploy.yml",
                     b"docs/src/custom.js", b"docs/static/file.lock"):
            self.assertFalse(docs_path(path), path)
