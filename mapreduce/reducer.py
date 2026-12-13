
import sys

current_state = None
current_count = 0

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    state, count = line.split("\t", 1)
    count = int(count)

    if state == current_state:
        current_count += count
    else:
        if current_state is not None:
            print(f"{current_state}\t{current_count}")

        current_state = state
        current_count = count

if current_state is not None:
    print(f"{current_state}\t{current_count}")
