# Contributing

This is a personal reference project for learning airport operations analytics
with fictional data. Do not submit employer code, real passenger or employee
records, API credentials, operational logs, sensitive airport infrastructure
information, or copyrighted datasets without a compatible license.

Before proposing a change, describe the problem, expected result, and a small
reproducible example. Run the local demo and tests from the repository root:

    python -m unittest discover -s tests -v
    python scripts/local_demo.py --out demo-output --rows 1000 --seed 42

Use a new output directory for each run. Add a focused regression test for bug
fixes and separate reference architecture ideas from implemented behavior.
Cloud examples should remain opt-in, with no real resource deployment in CI.

Issues and pull requests are welcome; no response-time commitment is implied.
