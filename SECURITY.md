# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately, through **Security → Report a vulnerability** on the
GitHub repository (private vulnerability reporting). Do not open a public issue.

Include what is affected, how to reproduce it, and the impact you expect. You will get an
answer within a week. Once it is fixed and released, we will credit you in the release notes
unless you would rather not be named.

## Supported versions

Fixes go into the latest release.

## What is checked automatically

- **Dependencies:** every pull request, and weekly, are checked against known vulnerabilities
  (OSV), for Rust, Java and Go (`.github/workflows/audit.yml`).
- **Code:** CodeQL analyses the Rust, Go, Java and Python code and the workflows on every pull
  request, and weekly (`.github/workflows/codeql.yml`).
- **Secrets:** GitHub secret scanning, with push protection, refuses pushes that contain
  known kinds of credentials.
