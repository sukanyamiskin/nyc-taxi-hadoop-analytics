#!/usr/bin/env python3
"""
MAPPER: "Which hour of the day has the most taxi rides?"

Hadoop gives this script one block of the data. It reads it line by line
(one line = one ride) and, for every ride, prints:

    <hour>  TAB  1

e.g. a ride picked up at 18:42 becomes  "18<TAB>1".
It doesn't add anything up; that's the reducer's job.
"""
import sys

for line in sys.stdin:
    fields = line.strip().split(",")
    if len(fields) < 2:
        continue                         # skip broken lines
    pickup = fields[1]                   # e.g. "2024-01-01 18:42:55.000000"
    hour = pickup[11:13]                 # characters 11-12 -> "18"
    if hour.isdigit():
        print(f"{hour}\t1")
