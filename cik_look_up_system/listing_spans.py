"""Project completed listing observations into bounded export-enrichment scopes."""

from datetime import date

TAPE_MICS = {"A": "XNYS", "C": "XNAS"}
NAME_MICS = {"NYSE": "XNYS", "NASDAQ": "XNAS"}


def listing_spans(security, section):
    """Return None for legacy sections and an empty tuple for assessed unknown scope.

    Equal attributed tape observations can bound a run between the observations.
    Unknown or competing tape evidence breaks the run. Never extend a run to the
    unobserved ends of its assessment or bridge separate assessments.
    """
    label, start, stop = (section[key] for key in ("ticker", "first_session", "last_session"))
    assessed = False
    result = []
    for assessment in security.get("historical_listings") or ():
        if (
            assessment["symbol"] != label
            or assessment["last_session"] < start
            or assessment["first_session"] > stop
        ):
            continue
        assessed = True
        if "competing_published_owners" in assessment.get("limits", ()):
            continue
        daily = {}
        for row in assessment.get("observations", ()):
            session = row["session"]
            if not assessment["first_session"] <= session <= assessment["last_session"]:
                raise ValueError("historical listing observation exceeds its assessment")
            date.fromisoformat(session)
            mic = TAPE_MICS.get(row.get("tape"))
            if NAME_MICS.get(row.get("exchange")) != mic:
                mic = None
            daily.setdefault(session, set()).add(mic)
        first = last = current = None
        for session, choices in sorted(daily.items()):
            mic = next(iter(choices)) if len(choices) == 1 else None
            if mic is None or mic != current:
                if current and first <= stop and last >= start:
                    result.append((max(start, first), min(stop, last), current))
                first, current = session, mic
            last = session
        if current and first <= stop and last >= start:
            result.append((max(start, first), min(stop, last), current))
    if not assessed:
        return None
    spans = sorted(set(result))
    if any(left[1] >= right[0] for left, right in zip(spans, spans[1:])):
        raise ValueError("overlapping historical listing spans for a ticker section")
    return tuple(spans)
