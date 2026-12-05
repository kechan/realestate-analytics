import { useMemo, useState } from 'react';
import type { MouseEvent } from 'react';
import { ChevronRight, Search } from 'lucide-react';
import { buildImsHeatmap, defaultHeatmapFilters } from '../domain/imsHeatmap';
import type { HeatmapFilters, TuplePattern } from '../domain/imsHeatmap';
import { createSourceTupleMatcher } from '../domain/imsMappings';
import type { MappingReport, MlsidBreakdown } from '../domain/imsMappings';
import { imsPaths } from '../domain/imsRoutes';
import ImsReportControls from './ImsReportControls';
import ImsSourceTupleFilter from './ImsSourceTupleFilter';
import styles from './ImsMappingMonitor.module.css';

const number = new Intl.NumberFormat('en-CA');
const percent = new Intl.NumberFormat('en-CA', { style: 'percent', maximumFractionDigits: 2 });
const pageSize = 40;
const patterns: { value: '' | TuplePattern; label: string; description: string }[] = [
  { value: '', label: 'All tuples', description: 'Show every tuple that matches your search and minimum sales filters.' },
  { value: 'single', label: 'One MLSID',
    description: 'Show tuples whose sales all use one MLSID, even if that ID appears in more than one province.' },
  { value: 'within', label: 'Split within a province',
    description: 'Show tuples found under multiple MLSIDs, with all sales in the same known province.' },
  { value: 'across', label: 'Spans provinces',
    description: 'Show tuples found under multiple MLSIDs and in at least two known provinces.' },
];

interface FilterProps {
  filters: HeatmapFilters;
  onFiltersChange: (value: HeatmapFilters) => void;
}

interface Props extends FilterProps {
  report?: MappingReport;
  label: string;
  pending: boolean;
  goToUploads: (event: MouseEvent<HTMLAnchorElement>) => void;
}

export default function ImsHeatmap({ report, label, pending, goToUploads, filters, onFiltersChange }: Props) {
  const breakdown = report?.mlsid_breakdown;
  if (!report || !breakdown?.rows.length) return <div className={styles.empty}>
    <h2>{pending ? 'Preparing MLSID data' : !report ? 'No local IMS report' : breakdown ? 'No usable MLSIDs' : 'This report has no MLSID counts'}</h2>
    <p>{pending ? 'The heatmap will be available when the report is ready.'
      : !report ? 'Upload IMS CSVs to DuckDB, or open a saved report that includes MLSID counts.'
      : 'Use Local DuckDB to view MLSID counts from the uploaded IMS listings.'}</p>
    <a href={imsPaths.uploads} onClick={goToUploads}>Go to Upload CSVs</a>
  </div>;
  return <HeatmapResults key={report.read_at} report={report} breakdown={breakdown} label={label} pending={pending}
    filters={filters} onFiltersChange={onFiltersChange} />;
}

function HeatmapResults({ report, breakdown, label, pending, filters, onFiltersChange }: FilterProps & {
  report: MappingReport;
  breakdown: MlsidBreakdown;
  label: string;
  pending: boolean;
}) {
  const { open, search, tuple, pattern, minimum, sort } = filters;
  const [page, setPage] = useState(0);
  const [selection, setSelection] = useState<{ rowKey: string; label: string }>();
  const heatmap = useMemo(() => buildImsHeatmap(breakdown.rows), [breakdown]);
  const rows = useMemo(() => {
    const terms = search.trim().toLowerCase().split(/\s+/);
    const matchesTuple = createSourceTupleMatcher(tuple);
    return heatmap.rows.filter(row => (!pattern || row.pattern === pattern) && row.total >= Number(minimum)
      && matchesTuple(row.source) && terms.every(term => row.search.includes(term)))
      .sort((a, b) => (sort === 'share' ? b.largestShare - a.largestShare : 0) || b.total - a.total || a.label.localeCompare(b.label));
  }, [heatmap, search, tuple, minimum, sort, pattern]);
  const pageCount = Math.max(1, Math.ceil(rows.length / pageSize));
  const visible = rows.slice(page * pageSize, (page + 1) * pageSize);
  const update = (change: Partial<HeatmapFilters>) => {
    onFiltersChange({ ...filters, ...change });
    setPage(0);
    setSelection(undefined);
  };
  const unidentified = breakdown.missing_mlsid_count;
  const columns = heatmap.groups.flatMap(group => group.ids.map((id, index) => ({ id, province: group.province, first: index === 0 })));

  return <section className={styles.results} aria-label="IMS MLSID analysis">
    {unidentified > 0 && <p className={styles.note}>{number.format(unidentified)} retained rows have no MLSID and are excluded from the heatmap.</p>}
    <div className={styles.tableCard}>
      <div className={styles.filterBar}>
        <button type="button" className={styles.filterToggle} aria-expanded={open} aria-controls="ims-heatmap-filters"
          onClick={() => onFiltersChange({ ...filters, open: !open })}><ChevronRight size={15} aria-hidden="true" />Filters</button>
        <div className={styles.heatmapActions}>
          <button type="button" className={styles.heatmapReset} onClick={() => update({ ...defaultHeatmapFilters, open })}>Reset</button>
          <ImsReportControls report={report} label={label} busy={pending} />
        </div>
      </div>
      <div id="ims-heatmap-filters" hidden={!open}>
        <div className={styles.filters}>
          <label className={styles.search}><Search size={16} aria-hidden="true" /><input aria-label="Search tuples" placeholder="Search Type, SubType, Style"
            value={search} onChange={event => update({ search: event.target.value })} /></label>
          <label>Minimum sales<input type="number" min={0} step={1} value={minimum} placeholder="0"
            onChange={event => update({ minimum: event.target.value })} /></label>
          <label>Sort by<select value={sort} onChange={event => update({ sort: event.target.value })}>
            <option value="sales">Total sales</option><option value="share">Largest MLSID share</option>
          </select></label>
        </div>
        <ImsSourceTupleFilter value={tuple} onChange={value => update({ tuple: value })} />
        <div className={`${styles.sourceTabs} ${styles.heatmapPatterns}`} role="group" aria-label="Tuple distribution pattern">
          {patterns.map(({ value, label: name, description }) => <button key={value} type="button" title={description} aria-pressed={pattern === value}
            onClick={() => update({ pattern: value })}>{name}</button>)}
        </div>
      </div>
      <p className={styles.heatmapReadout} role="status">{selection && visible.some(row => row.key === selection.rowKey)
        ? selection.label : `${number.format(rows.length)} of ${number.format(heatmap.rows.length)} tuples · Darker cells hold more of the tuple’s sales.`}</p>
      {rows.length === 0 ? <p className={styles.noRows}>No tuples match these filters. Try another pattern, search, or minimum.</p>
        : <div className={styles.heatmapScroll} tabIndex={0} role="region" aria-label="Scrollable tuple by MLSID heatmap">
          <table>
            <caption className={styles.visuallyHidden}>Sales by source tuple and MLSID. Columns are grouped by province.</caption>
            <colgroup span={3} />{heatmap.groups.map(group => <colgroup key={group.province} span={group.ids.length} />)}
            <thead><tr>
              <th rowSpan={2} scope="col" className={styles.heatmapTuple}>Type / SubType / Style</th>
              <th rowSpan={2} scope="col">Sales</th><th rowSpan={2} scope="col">Largest share</th>
              {heatmap.groups.map(group => <th key={group.province} colSpan={group.ids.length} scope="colgroup" className={styles.heatmapGroup}>{group.province}</th>)}
            </tr><tr>{columns.map(({ id, first }) => <th key={id} scope="col" className={first ? styles.heatmapGroup : undefined}>{id}</th>)}</tr></thead>
            <tbody>{visible.map(row => <tr key={row.key}>
              <th scope="row" className={styles.heatmapTuple}>{row.label}</th><td className={styles.numeric}>{number.format(row.total)}</td>
              <td className={styles.numeric}>{percent.format(row.largestShare)}</td>
              {columns.map(({ id, province, first }) => {
                const count = row.counts.get(id) ?? 0;
                const share = count / row.total;
                const labelText = `${row.label} · ${province} · MLSID ${id} · ${number.format(count)} sales (${percent.format(share)})`;
                return <td key={id} className={first ? styles.heatmapGroup : undefined}>{count
                  ? <button type="button" title={labelText} aria-label={labelText} className={styles.heatCell}
                    style={{ backgroundColor: `rgb(29 101 144 / ${0.08 + 0.31 * share})` }}
                    onClick={() => setSelection({ rowKey: row.key, label: labelText })}>{number.format(count)}</button>
                  : <span className={styles.heatZero}>—</span>}</td>;
              })}
            </tr>)}</tbody>
          </table>
        </div>}
      <div className={styles.pagination}><p>{rows.length ? `${number.format(page * pageSize + 1)}–${number.format(Math.min((page + 1) * pageSize, rows.length))}` : '0'} of {number.format(rows.length)} tuples</p>
        <div><button type="button" disabled={page === 0} onClick={() => setPage(page - 1)}>Previous</button>
          <span>Page {page + 1} of {pageCount}</span>
          <button type="button" disabled={page + 1 >= pageCount} onClick={() => setPage(page + 1)}>Next</button></div></div>
    </div>
  </section>;
}
