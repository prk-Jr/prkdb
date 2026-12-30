"""Read only the original 14-slot Fast 100 B traces. No new measurements."""
import json
import sys
from pathlib import Path
from statistics import mean

ROLL_IDS = {2785, 5567, 8349, 11128}


def split(row, candidate):
    if (not isinstance(row, list) or len(row) != 14
            or any(type(x) is not int or x < 0 for x in row)
            or row[11] > 1 or row[12:] != [0, 1]):
        raise ValueError("invalid sample or unexpected predecessor/ack count")
    if not candidate and any(row[i] for i in (3, 8, 9, 11)):
        raise ValueError("candidate slots present on baseline")
    # The WAL writer can send its reply while the submitting thread is
    # still inside enqueue. Neither event is ordered before the other.
    for branch in (4, 5):
        order = ([0, 1, 2, 3, branch, 6, 7, 8, 9, 10] if candidate
                 else [0, 1, 2, branch, 6, 7, 10])
        stamps = [row[i] for i in order]
        if not stamps[0] or stamps != sorted(stamps):
            raise ValueError("missing or reordered stamp")
    end = max(row[4], row[5])
    return row[4] - row[0], end - row[4], row[6] - end, row[10] - row[6]


def analyze(path, candidate):
    samples = []
    early = 0
    last = 0
    with path.open() as log:
        for line in log:
            if not line.startswith("ROW "):
                raise ValueError(f"unexpected trace line in {path}")
            row = json.loads(line[4:])
            spans = split(row, candidate)
            if row[0] < last:
                raise ValueError("overlapping foreground records")
            last = row[10]
            early += row[5] < row[4]
            samples.append(spans)
    if len(samples) != 12000:
        raise ValueError("incomplete trace")
    rolls = [s[1] for i, s in enumerate(samples, 1001) if i in ROLL_IDS]
    return [round(mean(span)) for span in zip(*samples)], round(sum(rolls)/len(samples)), early


if __name__ == "__main__":
    print("round build [submit,remaining_wait,resume,finish] roll_share_of_wait early_replies")
    for i in range(4):
        for name in ("base", "head"):
            source = Path(sys.argv[1]) / f"fast-100-pair{i}-trace{name}.err"
            print(i + 1, name, *analyze(source, name == "head"))
