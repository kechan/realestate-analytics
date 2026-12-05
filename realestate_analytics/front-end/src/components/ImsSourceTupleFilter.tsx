import { sourceTupleFields } from '../domain/imsMappings';
import type { SourceTupleFilter } from '../domain/imsMappings';
import styles from './ImsMappingMonitor.module.css';

interface Props {
  value: SourceTupleFilter;
  onChange: (value: SourceTupleFilter) => void;
}

export default function ImsSourceTupleFilter({ value, onChange }: Props) {
  return <fieldset className={styles.tupleFilter}>
    <legend>Source tuple</legend>
    <div className={styles.tupleFields}>
      {sourceTupleFields.map(field => <label key={field}>{field}
        <input value={value[field]} placeholder="Any"
          onChange={event => onChange({ ...value, [field]: event.target.value })} />
      </label>)}
    </div>
  </fieldset>;
}
