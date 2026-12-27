import unittest

from scripts.ci_affected import affected


class AffectedSuiteTests(unittest.TestCase):
    def check(self, paths, backend, frontend):
        self.assertEqual(affected(paths), {'backend': backend, 'frontend': frontend}, paths)

    def test_one_sided_changes_skip_the_other_side(self):
        self.check(['app/graph.py', 'tests/test_graph_paths.py', 'README.md'], True, False)
        self.check(['frontend/src/lib/api.ts', 'docs/design/README.md'], False, True)

    def test_app_modules_behind_the_browser_fixture_run_the_frontend(self):
        self.check(['app/timeline.py'], True, True)
        self.check(['app/source_dates.py'], True, True)  # reached only through another app module

    def test_mixed_unknown_workflow_and_empty_changes_run_everything(self):
        for paths in (['app/graph.py', 'frontend/package.json'], ['new-folder/file'], [], ['scripts/ci_affected.py'],
                      ['frontend/tests/accuracy_fixture.py'],
                      ['.github/workflows/container-images.yml'], ['"frontend/quoted\\303\\251.ts"']):
            self.check(paths, True, True)


if __name__ == '__main__':
    unittest.main()
