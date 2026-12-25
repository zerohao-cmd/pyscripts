const recentCount = 5;
const pageSize = 10;

/** Both APIs return newest-first lists. A null page selects the recent preview. */
export function versionPage<T>(items: T[], page: number | null) {
  const hasHistory = items.length > recentCount;
  const expanded = page !== null && hasHistory;
  const count = Math.ceil(items.length / pageSize);
  const current = Math.min(page ?? 1, count);
  const start = expanded ? (current - 1) * pageSize : 0;
  const visible = items.slice(start, start + (expanded ? pageSize : recentCount));
  return { hasHistory, expanded, current, count, visible };
}
