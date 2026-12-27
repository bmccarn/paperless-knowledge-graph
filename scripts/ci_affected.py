"""Read changed paths on stdin and print which CI suites they can affect, as GitHub step outputs.

An unrecognized path, or no path at all, selects every suite.
"""
import ast
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = 'frontend/tests/accuracy_fixture.py'
# The fixture's imports decide this selection, and tests/test_ci_affected.py checks them.
EVERYTHING = ('.github/', 'scripts/ci_affected.py', FIXTURE)
FRONTEND_ONLY = ('frontend/', 'docs/design/')
# No frontend check reads these, except the app modules that the browser fixture imports.
BACKEND_ONLY = ('app/', 'tests/', 'scripts/', 'evals/', 'examples/', 'docs/', 'requirements.', 'Dockerfile',
                'docker-compose.yml', '.dockerignore', '.env.example', 'README.md', 'CONTEXT.md', 'AGENTS.md')


def fixture_modules():
    """The app files that the synthetic browser backend imports, directly or through another app file."""
    found, queue = {'app/__init__.py'}, [FIXTURE]
    while queue:
        path = ROOT / queue.pop()
        if not path.exists():
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                base = '.'.join(filter(None, ['app' if node.level else '', node.module]))
                names = [base, *(f'{base}.{alias.name}' for alias in node.names)]
            else:
                continue
            new = {name.replace('.', '/') + '.py' for name in names if name.startswith('app.')} - found
            found |= new
            queue += new
    return found


def affected(paths):
    everything = not paths or any(path.startswith(EVERYTHING) for path in paths)
    shared = fixture_modules()
    return {
        'backend': everything or not all(path.startswith(FRONTEND_ONLY) for path in paths),
        'frontend': everything or any(path in shared or path.startswith(FRONTEND_ONLY)
                                      or not path.startswith(BACKEND_ONLY) for path in paths),
    }


if __name__ == '__main__':
    for suite, needed in affected(sys.stdin.read().splitlines()).items():
        print(f'{suite}={str(needed).lower()}')
