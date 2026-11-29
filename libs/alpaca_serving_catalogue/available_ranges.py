"""Project accepted observations around explicit physically absent sessions."""

from bisect import bisect_left, bisect_right

VERSION = 1


def project(record, dates, missing):
    """Keep actual rows and labels; absence neither removes rows nor explains a gap."""
    holes = sorted(day for day in missing if record["first_session"] < day < record["last_session"])
    ranges = []
    for run in record["ticker_ranges"]:
        left = bisect_left(dates, run["first_session"])
        stop = bisect_right(dates, run["last_session"])
        for day in holes:
            if not run["first_session"] <= day <= run["last_session"]:
                continue
            right = bisect_left(dates, day, left, stop)
            if left < right:
                ranges.append({**run, "first_session": dates[left], "last_session": dates[right - 1]})
            left = right
        if left < stop:
            ranges.append({**run, "first_session": dates[left], "last_session": dates[stop - 1]})
    return {
        **record,
        "ticker_ranges": ranges,
        "coverage": {**record["coverage"], "unresolved_missing_sessions": holes},
    }
