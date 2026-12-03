#!/usr/bin/env python3
"""Hadoop Streaming reducer: sum category totals after Hadoop key sorting."""
import sys


def reduce_lines(lines):
    last, counts = None, [0, 0, 0]
    for line in lines:
        category, n, chars, words = line.rstrip('\n').split('\t')
        if last is not None and category != last:
            yield f'{last}\t{counts[0]}\t{counts[1]}\t{counts[2]}'
            counts = [0, 0, 0]
        last = category
        counts[0] += int(n)
        counts[1] += int(chars)
        counts[2] += int(words)
    if last is not None:
        yield f'{last}\t{counts[0]}\t{counts[1]}\t{counts[2]}'


if __name__ == '__main__':
    for result in reduce_lines(sys.stdin):
        print(result)
