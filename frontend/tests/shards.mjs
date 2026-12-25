/** Approximate CI seconds per browser check. They only balance the shards; the runner prints the current times. */
const seconds = {
  "page-titles-ui": 54, "query-page-ui": 25, "ask-restore-ui": 54, "dashboard-status-ui": 21, "completion-ui": 27,
  "graph-overview-ui": 25, "graph-overview-follow-ui": 26, "graph-overview-density-ui": 57, "graph-overview-mentions-ui": 50,
  "graph-timeline-ui": 25, "entity-review-ui": 25, "tokens-type-ui": 47,
  "visual-desktop-dark": 103, "visual-desktop-light": 103, "visual-phone-dark": 103, "visual-phone-light": 103,
};
const cost = name => seconds[name] ?? 12;

/** Names for one shard, in their original order. The longest checks are placed first, each on the emptiest shard. */
export function shardOf(names, part, parts) {
  const shards = Array.from({ length: parts }, () => ({ total: 0, names: new Set() }));
  for (const name of [...names].sort((a, b) => cost(b) - cost(a))) {
    const emptiest = shards.reduce((least, shard) => shard.total < least.total ? shard : least);
    emptiest.names.add(name);
    emptiest.total += cost(name);
  }
  return names.filter(name => shards[part - 1].names.has(name));
}
