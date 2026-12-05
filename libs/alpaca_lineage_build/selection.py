"""In-memory lookup of affected ticker links, built once per lineage invocation."""

from collections import defaultdict

from .contract import MAX_CLOSURE, LineageError


def pricing_group_keys(index, symbols):
    """Lend a transport grouping from already selected, sorted lineage memberships."""
    entries = index["symbols"]
    return {
        symbol: members[0]
        for symbol in symbols
        if len(members := entries.get(symbol, {}).get("group_members", ())) > 1
    }


def published_group(index, symbol):
    return {symbol, *index["symbols"].get(symbol, {}).get("group_members", ())}


def incomplete_history_group(seed, group, restricted):
    return {
        "symbol": seed,
        "status": "failed",
        "affected": sorted(group),
        "blocked_group_symbols": sorted(group.intersection(restricted)),
        "error": "affected group has an incomplete retained-history check",
        "processed": [],
    }


class DependencyGraph:
    # Freshly restored pipeline state has no process-local restriction cache.
    revision = 0

    # Indexed dependency/UUID links select the complete work group in memory.
    # They are not identity merges. DO NOT discover the same membership by opening
    # every receipt or infer a single public identity from graph connectivity.
    def __init__(self, entries):
        self.dependencies = {}
        self.assets = {}
        self.dependants = defaultdict(set)
        self.members = defaultdict(set)
        self.update(entries)

    def update(self, entries):
        changed = False
        for symbol, entry in entries.items():
            if "sha256" in entry and "group_members" not in entry:
                raise LineageError(
                    "lineage group membership incomplete; run alpaca-cli-eod lineage migrate-index"
                )
            # Current evidence may drop a link before its complete publication
            # has been retired. Select the previous group from the index until
            # the producer replaces every contribution in one journal.
            dependencies = set(entry["dependencies"]) | set(entry.get("group_members", ()))
            assets = set(entry["asset_ids"])
            if dependencies == self.dependencies.get(symbol) and assets == self.assets.get(symbol):
                continue
            changed = True
            for label in self.dependencies.get(symbol, ()):
                self.dependants[label].discard(symbol)
            for asset in self.assets.get(symbol, ()):
                self.members[asset].discard(symbol)
            self.dependencies[symbol] = dependencies
            self.assets[symbol] = assets
            for label in self.dependencies[symbol]:
                self.dependants[label].add(symbol)
            for asset in self.assets[symbol]:
                self.members[asset].add(symbol)
        if changed:
            self.revision += 1

    def closure(self, seeds, asset_ids=()):
        pending = set(seeds)
        for asset in asset_ids:
            pending.update(self.members.get(asset, ()))
        result = set()
        while pending:
            symbol = pending.pop()
            if symbol in result:
                continue
            result.add(symbol)
            if len(result) > MAX_CLOSURE:
                raise LineageError(f"lineage closure exceeds {MAX_CLOSURE} labels; no notices consumed")
            pending.update(self.dependencies.get(symbol, ()))
            pending.update(self.dependants.get(symbol, ()))
            for asset in self.assets.get(symbol, ()):
                pending.update(self.members.get(asset, ()))
            pending.difference_update(result)
        return result
