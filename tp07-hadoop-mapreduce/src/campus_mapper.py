#!/usr/bin/env python3
import csv
import sys

by_event = sys.argv[1:] == ["event-type"]
for row in csv.reader(sys.stdin):
    if len(row) != 5 or row[0] == "event_id":
        continue
    _, _, event_type, department, _ = map(str.strip, row)
    if by_event and event_type:
        print(f"{event_type}\t1")
    if not by_event and event_type == "check-in":
        print(f"{department}\t1")
