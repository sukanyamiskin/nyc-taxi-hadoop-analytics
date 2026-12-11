#!/usr/bin/env python3
"""
REDUCER: adds up the 1s for each hour.

Between map and reduce, Hadoop SORTS all mapper output by key (the "shuffle"),
so every line for the same hour arrives together:

    00  1
    00  1
    01  1   <- key changed: print the total for 00, start counting 01
    ...

Output:  <hour>  TAB  <total rides>
"""
import sys

current_hour, count = None, 0

for line in sys.stdin:
    hour, value = line.strip().split("\t")
    if hour == current_hour:
        count += int(value)
    else:
        if current_hour is not None:
            print(f"{current_hour}\t{count}")
        current_hour, count = hour, int(value)

if current_hour is not None:
    print(f"{current_hour}\t{count}")
