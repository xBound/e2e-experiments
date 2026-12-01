"""Clear system caches using a sudo password held in memory for one experiment."""

import getpass
import os
import platform
import subprocess


def cache_clearing_enabled():
    return platform.system() != 'Darwin'


def cache_policy():
    return 'sync and drop_caches=3' if cache_clearing_enabled() else 'cache clearing skipped on macOS'


def get_sudo_password():
    if not cache_clearing_enabled() or os.geteuid() == 0:
        return None
    return os.environ.get('SUDO_PASSWORD') or getpass.getpass(
        'Sudo password (reused for all cache resets in this run): ')


def clear_caches(log_path, *, password=None):
    """Drop Linux caches before a mode; record a skip on macOS."""
    if not cache_clearing_enabled():
        log_path.write_text('Cache clearing skipped on macOS.\n')
        return
    command = ['sh', '-c', 'free && sync && echo 3 > /proc/sys/vm/drop_caches && free']
    password_input = None
    if os.geteuid() != 0:
        command = ['sudo', '-S', '-p', '', '--'] + command
        password_input = (password or '') + '\n'
    try:
        with log_path.open('w') as log:
            subprocess.run(command, input=password_input, text=True, stdout=log,
                           stderr=subprocess.STDOUT, check=True)
    except (OSError, subprocess.CalledProcessError) as exc:
        if log_path.is_file():
            diagnostic = log_path.read_text(errors='replace')
            if any(message in diagnostic for message in (
                    'incorrect password attempt', 'no password was provided', 'a password is required')):
                raise OSError(f'Cache clearing failed: sudo authentication rejected or missing. '
                              f'Rerun run.sh to validate the password; diagnostics: {log_path}.') from exc
        raise OSError(f'Cache clearing failed; check sudo access and {log_path}.') from exc
