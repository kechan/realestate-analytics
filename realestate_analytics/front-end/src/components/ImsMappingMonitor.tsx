import { useEffect, useMemo, useRef, useState } from 'react';
import type { MouseEvent } from 'react';
import { createPortal } from 'react-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { AlertTriangle, ArrowDown, ArrowUp, ChevronRight, CircleHelp, LayoutGrid, LockKeyhole, RefreshCw, Search, Table2, UploadCloud } from 'lucide-react';
import { api } from '../api';
import { defaultHeatmapFilters } from '../domain/imsHeatmap';
import { emptySourceTupleFilter, lookupOverrideLabel, selectMappings, sourceLabels, sourceTupleFields, statusLabels } from '../domain/imsMappings';
import type { LookupSource, MappingReport, MappingRow, MappingSort } from '../domain/imsMappings';
import { getImsPage, imsPaths } from '../domain/imsRoutes';
import type { ImsPage } from '../domain/imsRoutes';
import ImsCsvUploads from './ImsCsvUploads';
import ImsDatasetStatus from './ImsDatasetStatus';
import ImsHeatmap from './ImsHeatmap';
import ImsReportControls from './ImsReportControls';
import ImsSourceTupleFilter from './ImsSourceTupleFilter';
import styles from './ImsMappingMonitor.module.css';

const number = new Intl.NumberFormat('en-CA');
const count = (value: number) => number.format(value);
const PAGE_SIZE = 50;
const datasetStatusKey = ['ims-dataset-status'] as const;
const datasetReportKey = ['ims-dataset-report'] as const;
const queryOptions = { retry: false, refetchOnWindowFocus: false, refetchOnReconnect: false } as const;
const links = [
  { page: 'uploads', label: 'Upload CSVs', icon: UploadCloud },
  { page: 'table', label: 'Mapping table', icon: Table2 },
  { page: 'heatmap', label: 'Heatmap', icon: LayoutGrid },
] as const;
const columns: { key: MappingSort; label: string; width: number }[] = [
  { key: 'Province', label: 'Province', width: 105 },
  { key: 'Type', label: 'Type', width: 150 }, { key: 'SubType', label: 'SubType', width: 180 },
  { key: 'Style', label: 'Style', width: 190 }, { key: 'property_type', label: 'Property Type', width: 160 },
  { key: 'count', label: 'Count', width: 110 }, { key: 'algorithm_mapping', label: 'Base mapping', width: 155 },
  { key: 'override_mapping', label: lookupOverrideLabel, width: 155 }, { key: 'mapping_source', label: 'Current source', width: 160 },
  { key: 'lineage_status', label: 'Mapping check', width: 160 },
];
const MIN_WIDTH = 80;
type HelpColumn = 'property_type' | 'algorithm_mapping' | 'override_mapping';

function RawValue({ value }: { value: string | null }) {
  if (value === null) return <span className={styles.missing}>Missing</span>;
  if (value === '') return <span className={styles.missing}>Empty string</span>;
  return <><span className={styles.raw} title={JSON.stringify(value)}>{value}</span>
    {value !== value.trim() && <small className={styles.whitespace}>Whitespace</small>}</>;
}

function Source({ row }: { row: MappingRow }) {
  return <details className={styles.sourceDetail}>
    <summary>{sourceLabels[row.mapping_source]}</summary>
    <dl>
      <div><dt>{row.base_origin === 'algorithm' ? 'Algorithm (new tuple)' : 'Base mapping'}</dt><dd>{count(row.algorithm_count)}</dd></div>
      <div><dt>{lookupOverrideLabel}</dt><dd>{count(row.override_count)}</dd></div>
      <div><dt>AB duplex rule</dt><dd>{count(row.provincial_count)}</dd></div>
      <div><dt>No local match</dt><dd>{count(row.unexplained_count)}</dd></div>
    </dl>
    {row.provincial_count > 0 && <p>The AB duplex rule takes precedence over the manual lookup and base mapping. Expected type: SEMI-DETACHED.</p>}
  </details>;
}

function Lookup({ source, label }: { source: LookupSource; label: string }) {
  return <div><h3>{label}</h3><code>{source.file}</code>
    <p>{source.available ? `${count(source.rows)} rows · ${count(source.duplicate_rows)} duplicate-key rows · ${count(source.blank_rows)} blank rows`
      : `Unavailable (${source.issue || 'unknown reason'}).`}</p>
    {source.modified_at && <p>Modified {new Date(source.modified_at).toLocaleString()}</p>}
    {source.sha256 && <p className={styles.hash}>SHA-256 {source.sha256}</p>}</div>;
}

export default function ImsMappingMonitor() {
  const [view, setView] = useState(() => getImsPage(window.location.pathname) ?? 'table');
  const title = useRef<HTMLHeadingElement>(null);
  const navigate = (next: ImsPage) => {
    if (window.location.pathname === imsPaths[next]) return;
    window.history.pushState(null, '', imsPaths[next]);
    setView(next);
  };
  const follow = (event: MouseEvent<HTMLAnchorElement>, next: ImsPage) => {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    navigate(next);
  };
  useEffect(() => {
    const restore = () => setView(getImsPage(window.location.pathname) ?? 'table');
    window.addEventListener('popstate', restore);
    return () => window.removeEventListener('popstate', restore);
  }, []);
  const pageTitle = view === 'heatmap' ? 'MLSID heatmap' : links.find(link => link.page === view)!.label;
  useEffect(() => { document.title = `${pageTitle} · IMS Property Type · Market Explorer`; }, [pageTitle]);
  useEffect(() => { title.current?.focus(); }, [view]);
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [heatmapFilters, setHeatmapFilters] = useState(defaultHeatmapFilters);
  const [search, setSearch] = useState('');
  const [tuple, setTuple] = useState(emptySourceTupleFilter);
  const [conflicts, setConflicts] = useState(false);
  const [source, setSource] = useState('');
  const [storedType, setStoredType] = useState('');
  const [check, setCheck] = useState('');
  const [sort, setSort] = useState<MappingSort | null>(null);
  const [direction, setDirection] = useState<'asc' | 'desc'>('asc');
  const [widths, setWidths] = useState(() => columns.map(column => column.width));
  const [helpPosition, setHelpPosition] = useState<{ left: number; top: number; key: HelpColumn } | null>(null);
  const helpTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => { if (helpTimer.current) clearTimeout(helpTimer.current); }, []);
  const [page, setPage] = useState(0);
  const [activeSource, setActiveSource] = useState<'local' | 'snapshot' | 'elasticsearch'>('local');
  const [snapshot, setSnapshot] = useState<{ report: MappingReport; label: string }>();
  const [queueVersion, setQueueVersion] = useState(0);
  const [importingSnapshot, setImportingSnapshot] = useState(false);
  const [groupByProvince, setGroupByProvince] = useState(false);
  const queryClient = useQueryClient();
  const status = useQuery({ queryKey: datasetStatusKey, queryFn: ({ signal }) => api.imsDatasetStatus(signal),
    enabled: view === 'uploads', ...queryOptions });
  const upload = useMutation({ mutationFn: (files: File[]) => api.uploadImsDataset(files, new AbortController().signal),
    onSuccess: async result => {
      queryClient.setQueryData(datasetStatusKey, result);
      await queryClient.invalidateQueries({ queryKey: datasetReportKey, refetchType: 'none' });
      setQueueVersion(current => current + 1);
      setActiveSource('local');
    }, retry: false });
  const useSnapshot = activeSource === 'snapshot';
  const useLocalReport = view !== 'uploads' && !useSnapshot && (view === 'heatmap' || activeSource === 'local');
  const localReport = useQuery({ queryKey: datasetReportKey, enabled: useLocalReport && !upload.isPending,
    ...queryOptions, gcTime: Infinity,
    queryFn: async ({ signal }) => {
      const saved = await api.imsDatasetReport(signal);
      if (!saved.stale || saved.issue) return saved;
      try {
        return await api.refreshImsDatasetReport(signal);
      } catch (error) {
        if (signal.aborted) throw error;
        return { ...saved, issue: error instanceof Error ? error.message : 'Could not rebuild the local report.' };
      }
    } });
  const openSnapshot = (saved: { report: MappingReport; label: string }) => {
    setSnapshot(saved);
    setActiveSource('snapshot');
    resetProvinceView();
    clear();
    if (getImsPage(window.location.pathname) === 'uploads') navigate('table');
  };
  const report = useQuery({ queryKey: ['ims-mappings'], queryFn: ({ signal }) => api.imsMappings(signal),
    enabled: false, retry: false, staleTime: Infinity, refetchOnWindowFocus: false, refetchOnReconnect: false });
  const requestProductionScan = () => {
    if (window.confirm('Run an expensive Production ES scan?\n\nThis scans ES document source across the entire IMS sold index. It can place significant CPU and disk load on Production Elasticsearch. Use this sparingly.\n\nChoose OK to execute the full scan, or Cancel to send no request.')) {
      setActiveSource('elasticsearch'); clear();
      void report.refetch();
    }
  };
  const isCSV = activeSource !== 'elasticsearch';
  const csvResult = useSnapshot ? snapshot?.report : localReport.data?.report ?? undefined;
  const resultName = useSnapshot ? snapshot?.label ?? 'Saved report' : 'Local DuckDB';
  const helpText: Record<HelpColumn, string> = {
    property_type: isCSV
      ? 'Computed using the production mapper. It uses saved base mappings for known tuples, infers new ones, then applies any match from the override lookup. The Alberta duplex rule takes precedence where it applies.'
      : 'The property type stored on the IMS sold listing in Production Elasticsearch.',
    algorithm_mapping: isCSV
      ? 'The production mapper reuses saved base mappings first and classifies only unseen tuples. No mappings are saved.'
      : 'Saved mapper lookup for this source tuple. Existing cached values are reused and may differ from what the current algorithm would produce if run again.',
    override_mapping: 'Read from the saved ims_property_type_lookup_df dataframe. A non-null lookup override takes precedence over the base mapping. The AB duplex rule takes precedence over both.',
  };
  const data = isCSV ? csvResult : report.data;
  const provinceBreakdown = isCSV ? data?.province_breakdown : undefined;
  const provinceView = groupByProvince ? provinceBreakdown : undefined;
  const grouped = provinceView || data;
  const visibleColumns = columns.map((column, index) => ({ column, index }))
    .filter(({ column }) => column.key !== 'Province' || provinceView);
  const busy = report.isFetching || upload.isPending || (useLocalReport && localReport.isFetching);
  const reportIssue = useLocalReport && (localReport.error?.message || localReport.data?.issue);
  const scanIssue = view === 'table' && !isCSV && report.error;
  const selectSource = (selection: typeof activeSource) => { setActiveSource(selection); resetProvinceView(); clear(); };
  const effectiveSort = sort === 'Province' && !provinceView ? null : sort;
  const rows = useMemo(() => selectMappings(grouped?.rows || [], search, conflicts, source, storedType, check, effectiveSort, direction, tuple),
    [grouped, search, conflicts, source, storedType, check, effectiveSort, direction, tuple]);
  const types = useMemo(() => [...new Set(grouped?.rows.map(row => row.property_type).filter((value): value is string => value !== null))].sort(), [grouped]);
  const lastPage = Math.max(0, Math.ceil(rows.length / PAGE_SIZE) - 1);
  const currentPage = Math.min(page, lastPage);
  const start = currentPage * PAGE_SIZE;
  const updateFilter = (change: () => void) => { change(); setPage(0); };
  const resetProvinceView = () => {
    setGroupByProvince(false);
    if (sort === 'Province') setSort(null);
  };
  const changeSort = (column: MappingSort) => {
    if (column !== sort) { setSort(column); setDirection('asc'); }
    else if (direction === 'asc') setDirection('desc');
    else { setSort(null); setDirection('asc'); }
    setPage(0);
  };
  const resize = (index: number, width: number) => setWidths(current => current.map((value, i) => i === index ? Math.min(2000, Math.max(MIN_WIDTH, width)) : value));
  const showHelp = (element: HTMLElement, delay: number, key: HelpColumn) => {
    if (helpTimer.current) clearTimeout(helpTimer.current);
    const rect = element.getBoundingClientRect();
    helpTimer.current = setTimeout(() => setHelpPosition({ left: Math.max(8, Math.min(rect.left, window.innerWidth - 268)), top: rect.top - 8, key }), delay);
  };
  const hideHelp = (delay: number) => {
    if (helpTimer.current) clearTimeout(helpTimer.current);
    helpTimer.current = setTimeout(() => setHelpPosition(null), delay);
  };
  const heading = (column: typeof columns[number], index: number) => <th key={column.key} scope="col" aria-sort={sort === column.key ? direction === 'asc' ? 'ascending' : 'descending' : 'none'}>
    <div className={styles.headerLabel}><button type="button" onClick={() => changeSort(column.key)}>{column.label}{sort === column.key && (direction === 'asc' ? <ArrowUp size={13} /> : <ArrowDown size={13} />)}</button>
      {(column.key === 'property_type' || column.key === 'algorithm_mapping' || column.key === 'override_mapping') && <button type="button" className={styles.helpButton} aria-label={`About ${column.label.toLowerCase()}`} aria-describedby={helpPosition?.key === column.key ? 'mapping-help' : undefined}
        onMouseEnter={event => showHelp(event.currentTarget, 500, column.key as HelpColumn)} onMouseLeave={() => hideHelp(250)}
        onFocus={event => showHelp(event.currentTarget, 0, column.key as HelpColumn)} onBlur={() => hideHelp(0)}><CircleHelp size={14} aria-hidden="true" /></button>}</div>
    <div className={styles.resizeHandle} role="separator" aria-label={`Resize ${column.label} column`} aria-orientation="vertical" aria-valuemin={MIN_WIDTH} aria-valuemax={2000} aria-valuenow={widths[index]} tabIndex={0}
      onKeyDown={event => { if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') { event.preventDefault(); resize(index, widths[index] + (event.key === 'ArrowRight' ? 10 : -10)); } }}
      onPointerDown={event => { event.preventDefault(); const startX = event.clientX; const startWidth = widths[index]; const handle = event.currentTarget;
        handle.setPointerCapture(event.pointerId);
        handle.onpointermove = move => resize(index, startWidth + move.clientX - startX);
        handle.onpointerup = handle.onpointercancel = () => { handle.onpointermove = null; handle.onpointerup = null; handle.onpointercancel = null; };
      }}><span aria-hidden="true">⋮</span></div></th>;
  const clear = () => {
    setSearch(''); setTuple(emptySourceTupleFilter); setConflicts(false); setSource(''); setStoredType(''); setCheck(''); setPage(0);
  };

  return <div className={styles.page}>
    <a href="#ims-content" className={styles.skip}>Skip to mapping monitor</a>
    <header className={styles.header}>
      <a href="/" className={styles.brand}>Market Explorer</a>
      <nav aria-label="Application"><a href="/">Markets</a><a href={imsPaths.table} onClick={event => follow(event, 'table')} aria-current="true">IMS property type mapping</a></nav>
      <span className={styles.readOnly}><LockKeyhole size={13} />PROD read-only</span>
    </header>
    <div className={styles.workspace}>
    <nav className={styles.rail} aria-label="IMS mapping pages">
      {links.map(({ page, label, icon: Icon }) => <a key={page} href={imsPaths[page]} onClick={event => follow(event, page)}
        aria-label={label} aria-current={view === page ? 'page' : undefined}>
        <Icon size={19} aria-hidden="true" /><span className={styles.railLabel} aria-hidden="true">{label}</span>
      </a>)}
    </nav>
    <main id="ims-content" className={styles.main}>
      <div className={styles.titleRow}><div className={view === 'heatmap' ? styles.heatmapTitle : undefined}>
        {view !== 'heatmap' && <p className={styles.eyebrow}>IMS sold listings</p>}
        <h1 ref={title} tabIndex={-1}>{pageTitle}</h1>
        {view === 'heatmap' && <p className={styles.eyebrow}>IMS sold listings</p>}
      </div>
        {view === 'table' && !isCSV && <button className={styles.productionButton} type="button" disabled={busy || importingSnapshot} onClick={requestProductionScan}>
          <RefreshCw size={16} className={report.isFetching ? styles.spinning : ''} />
          {report.isFetching ? 'Querying Production…' : report.data ? 'Refresh from ES' : 'Query Production ES'}</button>}
      </div>

      {(view === 'table' || (view === 'heatmap' && snapshot)) && <div className={styles.sourceTabs} role="group" aria-label="Result source">
        <button type="button" aria-pressed={useLocalReport} onClick={() => selectSource('local')}>Local DuckDB</button>
        {snapshot && <button type="button" aria-pressed={useSnapshot} onClick={() => selectSource('snapshot')}>Saved report</button>}
        {view === 'table' && <button type="button" aria-pressed={!isCSV} onClick={() => selectSource('elasticsearch')}>Production ES</button>}
      </div>}
      {upload.isPending && <p className={styles.progress} role="status">Uploading CSVs and merging listings into DuckDB…</p>}
      {importingSnapshot && <p className={styles.progress} role="status">Opening saved report…</p>}
      {useLocalReport && localReport.isFetching && <p className={styles.progress} role="status">Loading local mapping and MLSID counts…</p>}
      {reportIssue && <div className={`${styles.error} ${styles.reportIssue}`} role="alert">
        {csvResult ? 'Showing the previous report. ' : 'Could not load the local report. '}{reportIssue}
        <button type="button" disabled={localReport.isFetching} onClick={() => void localReport.refetch()}>Retry report</button>
      </div>}
      {view === 'table' && !isCSV && report.isFetching && <p className={styles.progress} role="status">ES is scanning the index and grouping exact source values. This can take a minute. Sorting and filtering the returned table will not run another ES query.</p>}
      {scanIssue && <div className={styles.error} role="alert"><strong>Could not complete the query.</strong> {scanIssue.message}</div>}
      <div hidden={view !== 'uploads'}>
        {view === 'uploads' && <ImsDatasetStatus status={status.data} error={status.error} onRetry={() => void status.refetch()} />}
        {upload.error && <div className={styles.error} role="alert">{upload.error.message}</div>}
        <ImsCsvUploads key={queueVersion} busy={busy || importingSnapshot} canUpload={!!status.data && !status.error} uploading={upload.isPending}
          onQueueChange={upload.reset} onUpload={upload.mutate} />
        <section className={`${styles.upload} ${styles.savedReport}`} aria-label="Saved report">
          <div><h2>Saved report</h2><p className={styles.note}>Open a previously exported IMS mapping report.</p></div>
          <ImsReportControls label="" busy={busy} onOpen={openSnapshot} onImportingChange={setImportingSnapshot} />
        </section>
      </div>
      {view === 'heatmap' && <ImsHeatmap report={csvResult} label={resultName}
        filters={heatmapFilters} onFiltersChange={setHeatmapFilters}
        pending={busy || importingSnapshot}
        goToUploads={event => follow(event, 'uploads')} />}
      {view === 'table' &&
      <div id="ims-results" role="region" aria-label={isCSV ? 'IMS report results' : 'Production ES results'} className={styles.results}>
      {!data && !busy && !reportIssue && !importingSnapshot && isCSV && <div className={styles.empty}>
        <h2>No local IMS listings</h2>
        <p>Upload IMS CSVs to DuckDB, or open a saved mapping report.</p>
        <a href={imsPaths.uploads} onClick={event => follow(event, 'uploads')}>Go to Upload CSVs</a>
      </div>}
      {!data && !busy && !isCSV && !scanIssue && <p className={styles.empty}>No Production result loaded. Query Production ES sparingly; each run requires confirmation.</p>}

      {data && grouped && <>
        <p className={styles.resultContext}>{isCSV ? useSnapshot ? `Saved report · Computed from ${resultName}`
          : `Local DuckDB · Report revision ${localReport.data?.status.report_revision ?? '—'}`
          : 'Production ES · Stored property types · All stored history'} · {new Date(data.read_at).toLocaleString()}</p>
        {isCSV && data.csv_input_row_count != null && <p className={styles.note}>
          {count(data.csv_input_row_count)} input rows · {count(data.csv_input_row_count - data.document_count)} duplicates removed
          {data.csv_unidentified_row_count ? ` · ${count(data.csv_unidentified_row_count)} rows without a usable listing ID were kept` : ''}
        </p>}
        {helpPosition && createPortal(<span id="mapping-help" className={styles.headerHelp} role="tooltip" style={{ left: helpPosition.left, top: helpPosition.top }}>{helpText[helpPosition.key]}</span>, document.body)}
        <dl className={styles.stats}>
          <div><dt>{isCSV ? 'Rows kept' : 'Sold records'}</dt><dd>{count(data.document_count)}</dd></div>
          <div><dt>Unique tuples</dt><dd>{count(grouped.tuple_count)}</dd></div>
          <div className={grouped.conflict_tuple_count ? styles.attention : ''}><dt>Conflicting tuples</dt><dd>{count(grouped.conflict_tuple_count)}</dd></div>
          <div><dt>{isCSV ? 'New tuples' : 'Mapping differences'}</dt><dd>{count(isCSV ? grouped.new_tuple_count || 0 : data.different_document_count)}</dd></div>
        </dl>
        {grouped.conflict_tuple_count > 0 && <div className={styles.warning} role="status"><AlertTriangle size={20} />
          <div><strong>{count(grouped.conflict_tuple_count)} {grouped.conflict_tuple_count === 1 ? 'tuple has' : 'tuples have'} more than one {isCSV ? 'computed' : 'stored'} classification{provinceView ? ' within a province' : ''}</strong>
            <p>{count(grouped.conflict_document_count)} records are associated with {grouped.conflict_tuple_count === 1 ? 'this tuple' : 'these tuples'}. Provincial rules, source conventions, or past mapping changes may explain a split; it is a review signal.</p></div>
          <button type="button" onClick={() => { setFiltersOpen(true); updateFilter(() => setConflicts(true)); }}>Review conflicts</button></div>}
        {(data.unexplained_document_count > 0 || data.missing_property_type_count > 0) && <p className={styles.note}>
          {count(data.unexplained_document_count)} records have no current local mapping match. {count(data.missing_property_type_count)} records have no {isCSV ? 'computed' : 'stored'} property type. Both remain included in counts.</p>}
        {(!data.sources.algorithm_cache.available || !data.sources.overrides.available) && <p className={styles.error} role="status">Local mapping comparison is incomplete because a lookup file is unavailable. ES classifications and counts are complete; see mapping file details below.</p>}
        <details className={styles.explanation}><summary>How to read mapping lineage</summary>
          <p><strong>Property type</strong> {isCSV ? 'is computed from the report’s source listings using the import workflow. Saved base mappings win for known tuples. Only unseen tuples run through the algorithm.' : 'is the classification already assigned to each sold record in Elasticsearch. Base mapping is the saved base lookup, not a fresh execution of the mapper.'} <strong>{lookupOverrideLabel}</strong> is the current override lookup.</p>
          <p>Current precedence: AB duplex rule → lookup override → base mapping. {isCSV ? 'Rows with a usable listing ID are deduplicated before grouping. The last occurrence in file and row order wins. Existing propertyType values in the CSVs are ignored.' : 'The check compares that result with the stored type, weighted by record counts. ES does not store which rule or version originally assigned a type, so this is current consistency, not proven historical provenance.'}</p>
          <p>{isCSV ? 'Tuple values are trimmed just as in the importer. Missing keys use N/A for lookup.' : 'Tuples retain exact case, punctuation, and whitespace. Missing fields are distinct from the literal string “N/A”.'} No mapping files or ES documents are changed.</p>
        </details>
        <section className={styles.tableCard} aria-label="Mapping results" aria-busy={busy}>
          <div className={styles.filterBar}>
            <button type="button" className={styles.filterToggle} aria-expanded={filtersOpen} aria-controls="ims-mapping-filters"
              onClick={() => setFiltersOpen(open => !open)}><ChevronRight size={15} aria-hidden="true" />Filters</button>
            <span className={styles.groupedRows}>{count(rows.length)} of {count(grouped.row_count)} grouped rows</span>
            {(search || conflicts || source || storedType || check || sourceTupleFields.some(field => tuple[field] !== '')) &&
              <button type="button" className={styles.clearFilters} onClick={clear}>Clear filters</button>}
          </div>
          <div id="ims-mapping-filters" hidden={!filtersOpen}>
            <div className={styles.filters}>
              <label className={styles.search}><Search size={17} /><input aria-label="Search mappings" placeholder="Search by keyword" value={search} onChange={event => updateFilter(() => setSearch(event.target.value))} /></label>
              <label>Property Type<select value={storedType} onChange={event => updateFilter(() => setStoredType(event.target.value))}>
                <option value="">All types</option>{types.map(type => <option key={type}>{type}</option>)}<option value="__missing__">Missing</option></select></label>
              <label>Current source<select value={source} onChange={event => updateFilter(() => setSource(event.target.value))}>
                <option value="">All sources</option>{Object.entries(sourceLabels).map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label>
              <label>Mapping check<select value={check} onChange={event => updateFilter(() => setCheck(event.target.value))}>
                <option value="">All checks</option>{Object.entries(statusLabels).map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label>
            </div>
            <ImsSourceTupleFilter value={tuple} onChange={value => updateFilter(() => setTuple(value))} />
            <div className={styles.tableToolbar}><label className={styles.checkbox}><input type="checkbox" checked={conflicts} onChange={event => updateFilter(() => setConflicts(event.target.checked))} />Conflicts only</label>
              {isCSV && <label className={styles.provinceSwitch} title={provinceBreakdown ? undefined : 'This report has no province breakdown'}>
                <input type="checkbox" role="switch" checked={!!provinceView} disabled={!provinceBreakdown}
                  onChange={event => {
                    if (event.target.checked) setGroupByProvince(true);
                    else resetProvinceView();
                    setPage(0);
                  }} />
                <span className={styles.switchTrack} aria-hidden="true" />Group by Province
              </label>}
            </div>
          </div>
          <div className={styles.scroll} tabIndex={0} role="region" aria-label="Scrollable mapping table" onScroll={() => hideHelp(0)}>
            <table style={{ width: visibleColumns.reduce((total, { index }) => total + widths[index], 0) }}><caption>{isCSV ? `One row per ${provinceView ? 'province, ' : ''}normalized source tuple and computed property type. Counts cover the ${useSnapshot ? 'saved report' : 'local dataset'}.` : 'One row per exact source tuple and stored ES property type. Counts cover all provinces and stored history.'}</caption>
              <colgroup>{visibleColumns.map(({ column, index }) => <col key={column.key} style={{ width: widths[index] }} />)}</colgroup>
              <thead><tr>{visibleColumns.map(({ column, index }) => heading(column, index))}</tr></thead>
              <tbody>{rows.slice(start, start + PAGE_SIZE).map(row => <tr key={JSON.stringify([row.Province, row.Type, row.SubType, row.Style, row.property_type])} className={row.conflict ? styles.conflictRow : undefined}>
                {provinceView && <td>{row.Province ?? <span className={styles.missing}>Unknown</span>}</td>}
                <td><RawValue value={row.Type} /></td><td><RawValue value={row.SubType} /></td><td><RawValue value={row.Style} /></td>
                <td><strong><RawValue value={row.property_type} /></strong>{row.conflict && <small className={styles.conflictBadge}><AlertTriangle size={11} />{row.property_type_count} {isCSV ? 'computed' : 'stored'} types</small>}</td>
                <td className={styles.numeric}>{count(row.count)}</td>
                <td>{row.algorithm_mapping ?? <span className={styles.missing}>No match</span>}</td>
                <td>{row.override_mapping ?? <span className={styles.missing}>None</span>}</td>
                <td><Source row={row} /></td>
                <td><span className={`${styles.status} ${styles[row.lineage_status]}`}>{statusLabels[row.lineage_status]}</span>
                  {row.different_count > 0 && <small>{count(row.different_count)} {row.different_count === 1 ? 'record differs' : 'records differ'}</small>}
                  {row.unexplained_count > 0 && <small>{count(row.unexplained_count)} unknown</small>}</td>
              </tr>)}</tbody></table>
            {rows.length === 0 && <p className={styles.noRows}>No grouped rows match these filters.</p>}
          </div>
          <div className={styles.pagination}><p>{rows.length ? `${count(start + 1)}–${count(Math.min(start + PAGE_SIZE, rows.length))}` : '0'} of {count(rows.length)} rows</p>
            <div>{isCSV && <ImsReportControls report={data} label={resultName} busy={busy} />}
              <button type="button" disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)}>Previous</button>
              <span>Page {currentPage + 1} of {lastPage + 1}</span><button type="button" disabled={currentPage >= lastPage} onClick={() => setPage(currentPage + 1)}>Next</button></div></div>
        </section>
        <details className={styles.explanation}><summary>Mapping files and query details</summary>
          <p>{isCSV ? 'The report groups listings by source tuple and uses the production mapper for cache-first inference and lookup overrides. The monitor applies the Alberta duplex rule without modifying mapping files or ETL logs.' : `ES groups the entire index in ${data.scan_slices} sequential slices of one point-in-time snapshot. The API joins the grouped counts to these local files.`}</p>
          {isCSV && <p>Loaded mapper version: <code className={styles.hash}>{data.rules_version}</code>. Restart FastAPI after changes to production mapper code.</p>}
          <div className={styles.lookups}><Lookup source={data.sources.algorithm_cache} label="Base lookup" /><Lookup source={data.sources.overrides} label="Lookup overrides" /></div>
        </details>
      </>}
      </div>}
    </main>
    </div>
  </div>;
}
