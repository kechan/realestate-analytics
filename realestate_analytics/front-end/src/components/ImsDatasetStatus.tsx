import type { DatasetStatus } from '../domain/imsMappings';
import styles from './ImsMappingMonitor.module.css';

const count = new Intl.NumberFormat('en-CA');
const date = new Intl.DateTimeFormat('en-CA', { dateStyle: 'medium', timeZone: 'UTC' });
const day = (value: string | null) => value ? date.format(new Date(value)) : '—';

interface Props {
  status?: DatasetStatus;
  error?: Error | null;
  onRetry: () => void;
}

export default function ImsDatasetStatus({ status, error, onRetry }: Props) {
  const upload = status?.last_upload;
  return <section className={`${styles.upload} ${styles.datasetStatus}`} aria-label="Local DuckDB status">
    <h2>Local DuckDB</h2>
    {error && <div className={styles.error} role="alert">
      {error.message} <button type="button" onClick={onRetry}>Retry status</button>
    </div>}
    {!status && !error && <p className={styles.note} role="status">Loading dataset status…</p>}
    {status && <>
      <dl className={styles.datasetStats}>
        <div><dt>Stored listings</dt><dd>{count.format(status.row_count)}</dd></div>
        <div><dt>Earliest WrittenDate</dt><dd>{day(status.written_date_start)}</dd></div>
        <div><dt>Latest WrittenDate</dt><dd>{day(status.written_date_end)}</dd></div>
        <div><dt>Last upload</dt><dd>{upload ? new Date(upload.uploaded_at).toLocaleString() : '—'}</dd></div>
      </dl>
      {upload && <p className={styles.note} aria-live="polite">
        {count.format(upload.input_rows)} input rows from {count.format(upload.files.length)} {upload.files.length === 1 ? 'file' : 'files'}
        {' · '}{count.format(upload.inserted)} added · {count.format(upload.changed)} updated
        {' · '}{count.format(upload.unchanged)} unchanged · {count.format(upload.batch_duplicates)} duplicates within the batch
      </p>}
      {status.row_count > 0 && status.report_revision !== status.dataset_revision &&
        <p className={styles.note}>Open Mapping table or Heatmap to build reports for this dataset revision.</p>}
    </>}
  </section>;
}
