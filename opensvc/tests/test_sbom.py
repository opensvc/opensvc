import os
import subprocess
import sys

import pytest

ROOT = os.path.realpath(os.path.join(os.path.dirname(__file__), "..", ".."))
MAKE_SBOM = os.path.join(ROOT, "bin", "pkg", "make_sbom")


@pytest.mark.ci
def test_sbom_describes_the_vendored_code():
    """
    The SBOM must describe every vendored component, with the fingerprint of
    its files. A vendored code change must regenerate the SBOM with
    bin/pkg/make_sbom in the same change.
    """
    proc = subprocess.Popen([sys.executable, MAKE_SBOM, "--check"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = proc.communicate()
    assert proc.returncode == 0, err.decode("utf-8", "replace")
