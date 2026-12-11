"""End-to-end check using real Git writes and independent Git readback."""

from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from foundry_lost_receipt_demo.shadow import (
    LANDED, UNKNOWN, ShadowObserver, ShadowVerifier, SQLiteEvidenceStore,
)


@unittest.skipUnless(shutil.which("git"), "requires Git")
class RealGitWriteTest(unittest.TestCase):
    def test_real_ref_update_with_unavailable_receipt_and_independent_readback(self):
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work)
            repo = folder / "destination.git"
            db = folder / "evidence.sqlite"

            def git(*args, repo_path=repo, **kwargs):
                return subprocess.run(
                    ["git", "-C", str(repo_path), *args],
                    check=True, capture_output=True, text=True, **kwargs,
                ).stdout.strip()

            git("init", "--bare", str(repo), repo_path=folder)
            obj = git("hash-object", "-w", "--stdin", input="foundry local integration\n")
            first_ref, second_ref = "refs/foundry/first", "refs/foundry/second"
            dispatches = []
            lost = TimeoutError("local test discarded receipt after Git wrote the ref")

            def dispatch_and_discard_receipt():
                dispatches.append(first_ref)
                git("update-ref", first_ref, obj, "0" * len(obj))
                raise lost

            with SQLiteEvidenceStore(db) as store:
                observer = ShadowObserver(store)
                with self.assertRaises(TimeoutError) as caught:
                    observer.invoke("first", "try-1", dispatch_and_discard_receipt)
                self.assertIs(caught.exception, lost)
                self.assertEqual(dispatches, [first_ref])
                self.assertEqual(ShadowVerifier(store).assess("first", as_of=1).state, UNKNOWN)

            with SQLiteEvidenceStore(db) as reopened:
                verifier = ShadowVerifier(reopened)
                # Independent real readback, not the result of the original write.
                self.assertEqual(git("rev-parse", "--verify", first_ref), obj)
                verifier.add_evidence(dict(
                    evidence_id="first-git-readback", action_id="first", attempt_id="try-1",
                    source="destination", signal="landed", delivery_id=first_ref,
                    observed_as_of=2, reliable=True,
                ))
                self.assertEqual(verifier.assess("first", as_of=1).state, UNKNOWN)
                self.assertEqual(verifier.assess("first", as_of=2).state, LANDED)
                self.assertEqual(verifier.assess("first").distinct_deliveries, 1)

                observer = ShadowObserver(reopened)
                with self.assertRaises(subprocess.CalledProcessError):
                    observer.invoke("duplicate", "try-2", git, "update-ref",
                                    first_ref, obj, "0" * len(obj))
                self.assertEqual(verifier.assess("duplicate").state, UNKNOWN)
                self.assertEqual(git("rev-parse", "--verify", first_ref), obj)

                self.assertEqual(observer.invoke("second", "try-1", git, "update-ref",
                                                 second_ref, obj, "0" * len(obj)), "")
                self.assertEqual(git("rev-parse", "--verify", second_ref), obj)
                self.assertEqual(set(git("for-each-ref", "--format=%(refname)",
                                         "refs/foundry").splitlines()), {first_ref, second_ref})
