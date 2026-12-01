"""Dependency-free command-line memory-size parser for the measurement tools."""

import argparse
import math
import re


def memory_size(value):
    match = re.fullmatch(r'(\d+(?:\.\d+)?)\s*([KMGT]?)(I?B)?', value.upper())
    if not match:
        raise argparse.ArgumentTypeError('Use a memory size such as 8GiB or 2G.')
    number, prefix, suffix = match.groups()
    base = 1000 if suffix == 'B' else 1024
    size = float(number) * base ** ('KMGT'.index(prefix) + 1 if prefix else 0)
    if not math.isfinite(size) or size < 1:
        raise argparse.ArgumentTypeError('Memory must be positive and finite.')
    return int(size)
