#!/usr/bin/env python3
import csv
import sys
from datetime import datetime, time, timezone

for row in csv.reader(sys.stdin):
    if len(row) != 5 or row[0] == "event_id":
        continue
    _, student_id, event_type, department, event_time = map(str.strip, row)
    if event_type != "check-in":
        continue
    try:
        stamp = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    except ValueError:
        continue
    if stamp.tzinfo and stamp.astimezone(timezone.utc).time() > time(8, 15):
        print(f"{student_id}\t{department}\t{event_time}")
