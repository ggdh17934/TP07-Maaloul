#!/usr/bin/env python3
import sys
from itertools import groupby

records = (line.rstrip("\n").split("\t", 1) for line in sys.stdin if line.strip())
for key, group in groupby(records, key=lambda record: record[0]):
    print(f"{key}\t{sum(int(value) for _, value in group)}")
