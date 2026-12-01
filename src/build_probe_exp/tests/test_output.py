from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from build_probe_exp.utils.output import validate_output


class OutputTests(unittest.TestCase):
    def test_fresh_validates_only_the_configured_experiment_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            output = root / 'results/job'
            output.mkdir(parents=True)
            (output / 'results.json').write_text('old')
            config = dict(output=output, config_file=root / 'config.toml',
                          workload=root / 'workload.jsonl', database=root / 'database.duckdb',
                          subexpressions=root / 'actuals.jsonl')
            with patch('build_probe_exp.utils.output.ROOT', root):
                with self.assertRaisesRegex(ValueError, '--fresh'):
                    validate_output(config)
                self.assertEqual(validate_output(config, fresh=True), output)
                self.assertTrue((output / 'results.json').exists())
                for target in [root, root.parent, Path('/'), Path.home(), root / '.git',
                               root / '.git/objects', root / 'results/build_probe']:
                    with self.subTest(target=target), self.assertRaisesRegex(ValueError, 'protected'):
                        validate_output({**config, 'output': target}, fresh=True)
                for key in ['config_file', 'workload', 'database', 'subexpressions']:
                    with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'protected'):
                        validate_output({**config, key: output / 'input'}, fresh=True)
                link = root / 'linked-output'
                link.symlink_to(output, target_is_directory=True)
                with self.assertRaisesRegex(ValueError, 'protected'):
                    validate_output({**config, 'output': link}, fresh=True)
                self.assertEqual(validate_output({**config, 'output': root / 'new-run'}, fresh=True),
                                 root / 'new-run')


if __name__ == '__main__':
    unittest.main()
