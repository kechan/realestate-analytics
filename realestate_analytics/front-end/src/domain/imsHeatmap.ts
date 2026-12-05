import { emptySourceTupleFilter } from './imsMappings';
import type { MlsidCountRow, SourceTuple, SourceTupleFilter } from './imsMappings';

export type TuplePattern = 'single' | 'within' | 'across' | 'unknown';

export interface HeatmapFilters {
  open: boolean;
  search: string;
  tuple: SourceTupleFilter;
  pattern: '' | TuplePattern;
  minimum: string;
  sort: string;
}

export const defaultHeatmapFilters: HeatmapFilters = {
  open: false, search: '', tuple: emptySourceTupleFilter, pattern: '', minimum: '', sort: 'sales',
};

interface TupleCounts {
  source: SourceTuple;
  label: string;
  search: string;
  counts: Map<string, number>;
  provinces: Set<string | null>;
  total: number;
}

const numberOrder = new Intl.Collator('en-CA', { numeric: true });

export function buildImsHeatmap(rows: MlsidCountRow[]) {
  const tuples = new Map<string, TupleCounts>();
  const ids = new Map<string, Set<string | null>>();
  for (const row of rows) {
    const { Type, SubType, Style } = row;
    const fields = [Type, SubType, Style];
    const key = JSON.stringify(fields);
    let tuple = tuples.get(key);
    if (!tuple) {
      tuple = { source: { Type, SubType, Style }, label: fields.map(value => value ?? 'Missing').join(' / '),
        search: fields.map(value => value ?? 'Missing').join(' ').toLowerCase(), counts: new Map(), provinces: new Set(), total: 0 };
      tuples.set(key, tuple);
    }
    tuple.counts.set(row.MLSID, (tuple.counts.get(row.MLSID) ?? 0) + row.count);
    tuple.total += row.count;
    tuple.provinces.add(row.Province);
    let provinces = ids.get(row.MLSID);
    if (!provinces) { provinces = new Set(); ids.set(row.MLSID, provinces); }
    provinces.add(row.Province);
  }
  const groups = new Map<string, string[]>();
  for (const [id, provinces] of ids) {
    const known = [...provinces].filter(province => province !== null);
    const group = known.length > 1 ? 'Multiple provinces' : known[0] ?? 'Unknown province';
    const groupIds = groups.get(group);
    if (groupIds) groupIds.push(id);
    else groups.set(group, [id]);
  }
  return {
    groups: [...groups].sort(([left], [right]) => (left.length === 2 ? 0 : 1) - (right.length === 2 ? 0 : 1) || left.localeCompare(right))
      .map(([province, groupIds]) => ({ province, ids: groupIds.sort((a, b) => numberOrder.compare(a, b)) })),
    rows: [...tuples].map(([key, tuple]) => {
      const knownProvinces = tuple.provinces.size - Number(tuple.provinces.has(null));
      const pattern: TuplePattern = tuple.counts.size === 1 ? 'single' : knownProvinces > 1 ? 'across'
        : knownProvinces === 1 && !tuple.provinces.has(null) ? 'within' : 'unknown';
      const largestShare = Math.max(...tuple.counts.values()) / tuple.total;
      return { key, ...tuple, pattern, largestShare };
    }),
  };
}
