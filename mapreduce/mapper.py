
import sys

for line in sys.stdin:
    state = line.strip().upper()

    if state:
        print(f"{state}\t1")
