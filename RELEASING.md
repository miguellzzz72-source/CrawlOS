# Releasing CRAWLOS

Package versions come from git through `build_version/__init__.py`
(`pdm-backend` SCM versioning):

| Built from | Version | Publishable |
|---|---|---|
| `release/*` branch at an exact tag | the tag, e.g. `0.2.0` | Yes, PyPI release |
| `main` | next minor preview, e.g. `0.2.0a7` | Yes, PyPI pre-release |
| any other branch | `...+<git-hash>` local version | No, PyPI rejects local versions |

Tags must be plain PEP 440 versions such as `0.2.0` (no `v` prefix): the SCM
formatter uses `git describe --match *.*` and parses the tag with
`packaging.version.Version`.

Publishing is automated by `.github/workflows/publish.yml` using PyPI trusted
publishing (OIDC, no API token in the repository). It never runs on pushes to
`main`.

## Publishing a release

1. Make sure `main` is green in the unit-test workflow.
2. Create a release branch and an exact tag at the commit to release:

   ```bash
   git switch -c release/0.2.0
   git tag 0.2.0
   git push origin release/0.2.0 0.2.0
   ```

3. Pushing `release/*` triggers the **Publish to PyPI** workflow. It:
   - installs the locked dependencies (including the framework adapters and MCP
     integration),
   - refuses local/development versions,
   - verifies the release branch HEAD carries the exact tag matching the
     package version (the build fails on a release branch without an exact tag),
   - runs a SQLite smoke subset of the test suite,
   - builds the sdist and wheel with `pdm build`,
   - uploads `dist/` to PyPI through `pypa/gh-action-pypi-publish`.

On the first release, configure a trusted publisher on PyPI for the GitHub
repository and workflow `publish.yml` (workflow filename, no environment). If
a GitHub environment is later added to protect releases, configure the same
environment name on PyPI.

## Publishing a preview

Run the **Publish to PyPI** workflow manually (`workflow_dispatch`) with the
`main` branch selected. The version is `<next-minor>a<commits-since-tag>` and is
uploaded as a normal pre-release; users opt in with `pip install --pre crawlos`.

## Local verification

```bash
uvx --from pdm pdm install          # dev dependencies are installed by default
uvx --from pdm pdm build            # writes dist/*.whl and dist/*.tar.gz
```

Do not upload `dist/` manually; let the workflow publish so the version and
smoke tests are validated first.
