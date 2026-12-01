"""Expand xBound CLI argument grids shared by experiment runners."""

from itertools import product


def xbound_argument_grid(arguments):
    """Expand array-valued argument positions into an ordered Cartesian product."""
    if arguments is None:
        return []
    if not isinstance(arguments, list) or len(arguments) < 5:
        raise ValueError('xbound_args must contain at least five arguments.')
    axes = []
    for argument in arguments:
        values = argument if isinstance(argument, list) else [argument]
        if not values or any(not isinstance(value, str) or not value.strip()
                             or any(char in value for char in '\r\n\0') for value in values):
            raise ValueError('xbound_args entries must be nonempty single-line strings or nonempty arrays of those strings.')
        if len(values) != len(set(values)):
            raise ValueError('xbound_args grid choices must not contain duplicates.')
        axes.append(values)
    return [list(combination) for combination in product(*axes)]


if __name__ == '__main__':
    # Pipeline subprocess dispatch; grid selection stays internal to run.sh.
    import runpy
    import sys

    index = int(sys.argv[1])
    sys.argv = sys.argv[2:]
    namespace = runpy.run_path(sys.argv[0])
    entrypoint = namespace.get('cli', namespace.get('main'))
    entrypoint(xbound_index=index)
