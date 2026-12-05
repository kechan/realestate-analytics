import { useRef, useState } from 'react';
import { ArrowDown, ArrowUp, ChevronRight, FileSpreadsheet, GripVertical, UploadCloud } from 'lucide-react';
import styles from './ImsMappingMonitor.module.css';

interface Props {
  busy: boolean;
  canUpload: boolean;
  uploading: boolean;
  onUpload: (files: File[]) => void;
  onQueueChange: () => void;
}

export default function ImsCsvUploads({ busy, canUpload, uploading, onUpload, onQueueChange }: Props) {
  const [files, setFiles] = useState<{ id: number; file: File }[]>([]);
  const hasManualFileOrder = useRef(false);
  const nextFileId = useRef(0);
  const draggedFile = useRef<number | null>(null);
  const [dropTarget, setDropTarget] = useState<number | null>(null);
  const fileInput = useRef<HTMLInputElement>(null);
  const [fileError, setFileError] = useState('');
  const [dragging, setDragging] = useState(false);
  const dragDepth = useRef(0);
  const addFiles = (selected: File[]) => {
    if (!selected.length) return;
    if (selected.some(file => !file.name.toLowerCase().endsWith('.csv') || file.size === 0)) {
      setFileError('Choose non-empty .csv files.');
      return;
    }
    if (files.length + selected.length > 20) {
      setFileError('Choose up to 20 CSV files.');
      return;
    }
    onQueueChange();
    setFileError('');
    const added = selected.map(file => ({ id: nextFileId.current++, file }));
    const keepExistingOrder = hasManualFileOrder.current;
    const byModifiedTime = (a: typeof added[number], b: typeof added[number]) =>
      a.file.lastModified - b.file.lastModified;
    if (keepExistingOrder) added.sort(byModifiedTime);
    setFiles(current => keepExistingOrder
      ? [...current, ...added]
      : [...current, ...added].sort(byModifiedTime));
  };
  const removeFile = (index: number) => {
    onQueueChange();
    setFileError('');
    if (files.length === 1) hasManualFileOrder.current = false;
    setFiles(current => current.filter((_, position) => position !== index));
    fileInput.current?.focus();
  };
  const moveFile = (id: number, to: number) => {
    if (busy || to < 0 || to >= files.length) return;
    const from = files.findIndex(entry => entry.id === id);
    if (from === -1 || from === to) return;
    const reordered = [...files];
    const [entry] = reordered.splice(from, 1);
    reordered.splice(to, 0, entry);
    hasManualFileOrder.current = true;
    onQueueChange();
    setFiles(reordered);
  };
  const endFileDrag = () => {
    draggedFile.current = null;
    setDropTarget(null);
  };
  return (
      <details className={styles.upload} open aria-label="IMS CSV upload"
        onDragEnter={event => {
          if (draggedFile.current !== null || !event.dataTransfer.types.includes('Files')) return;
          event.preventDefault();
          dragDepth.current++;
          if (!busy) {
            event.currentTarget.open = true;
            setDragging(true);
          }
        }}
        onDragOver={event => {
          if (draggedFile.current === null && !event.dataTransfer.types.includes('Files')) return;
          event.preventDefault();
          event.dataTransfer.dropEffect = busy || draggedFile.current !== null ? 'none' : 'copy';
        }}
        onDragLeave={() => {
          if (draggedFile.current !== null) return;
          dragDepth.current = Math.max(0, dragDepth.current - 1);
          if (!dragDepth.current) setDragging(false);
        }}
        onDrop={event => {
          event.preventDefault();
          dragDepth.current = 0;
          setDragging(false);
          if (busy || draggedFile.current !== null || !event.dataTransfer.files.length) return;
          event.currentTarget.open = true;
          addFiles(Array.from(event.dataTransfer.files));
        }}>
        <summary className={styles.uploadSummary}>
          <h2><ChevronRight size={18} className={styles.uploadChevron} aria-hidden="true" />
            <FileSpreadsheet size={22} className={styles.uploadIcon} aria-hidden="true" />
            Add IMS CSVs <span className={styles.uploadHint}>Drop CSVs here or expand</span>
          </h2>
        </summary>
        <p className={styles.uploadIntro}>Add new sold listings and replace existing listings using the latest uploaded row.</p>
        <div className={styles.uploadControls}>
          <div className={`${styles.dropZone} ${dragging && !busy ? styles.dragging : ''}`} role="region" aria-label="CSV file drop zone" aria-disabled={busy}>
            <UploadCloud size={25} aria-hidden="true" />
            <div className={styles.dropMessage}><strong>{dragging ? 'Drop to add your CSVs' : 'Drag IMS CSVs here'}</strong><span>or choose files from your computer</span></div>
            <label className={styles.filePicker}>Choose Files<input ref={fileInput} type="file" aria-label="Upload IMS CSV" accept=".csv,text/csv" multiple disabled={busy} onChange={event => {
              addFiles(Array.from(event.target.files ?? [])); event.target.value = '';
            }} /></label>
            <div className={styles.selectedFiles} aria-live="polite">
              {files.length === 0 ? <p>No file selected</p> : <ol aria-label="CSV processing order" aria-describedby="ims-csv-order">
                {files.map(({ id, file }, index) => <li key={id}
                  className={dropTarget === id ? styles.fileDropTarget : undefined}
                  onDragOver={event => {
                    if (busy || draggedFile.current === null) return;
                    event.preventDefault();
                    event.stopPropagation();
                    event.dataTransfer.dropEffect = 'move';
                    setDropTarget(draggedFile.current === id ? null : id);
                  }}
                  onDragLeave={event => {
                    if (draggedFile.current !== null && !event.currentTarget.contains(event.relatedTarget as Node | null)) {
                      setDropTarget(target => target === id ? null : target);
                    }
                  }}
                  onDrop={event => {
                    if (draggedFile.current === null) return;
                    event.preventDefault();
                    event.stopPropagation();
                    moveFile(draggedFile.current, index);
                    endFileDrag();
                  }}>
                  <div className={styles.selectedFile}>
                    {files.length > 1 && <span className={styles.fileGrip} draggable={!busy}
                      title="Drag to reorder" aria-hidden="true"
                      onDragStart={event => {
                        event.dataTransfer.setData('text/plain', file.name);
                        event.dataTransfer.effectAllowed = 'move';
                        draggedFile.current = id;
                      }}
                      onDragEnd={endFileDrag}><GripVertical size={15} /></span>}
                    <span className={styles.fileName}>{file.name}</span>
                    {files.length > 1 && <div className={styles.fileOrderButtons}>
                      <button type="button" aria-label={`Move ${file.name} up`} title="Move up"
                        disabled={busy || index === 0} onClick={() => moveFile(id, index - 1)}><ArrowUp size={14} aria-hidden="true" /></button>
                      <button type="button" aria-label={`Move ${file.name} down`} title="Move down"
                        disabled={busy || index === files.length - 1} onClick={() => moveFile(id, index + 1)}><ArrowDown size={14} aria-hidden="true" /></button>
                    </div>}
                    <button className={styles.removeFile} type="button"
                      aria-label={files.length === 1 ? 'Remove selected file' : `Remove file ${index + 1}, ${file.name}`}
                      disabled={busy} onClick={() => removeFile(index)}>Remove</button>
                  </div>
                </li>)}
              </ol>}
            </div>
          </div>
          <button className={styles.primary} type="button" disabled={!files.length || busy || !canUpload} onClick={() => onUpload(files.map(entry => entry.file))}>
            {uploading ? 'Uploading to DuckDB…' : 'Upload to DuckDB'}</button></div>
        <p id="ims-csv-order" className={styles.note}>Files are initially sorted by last modified, <strong>oldest at the top and newest at the bottom</strong>. Check the order using the handles or arrows. After a manual reorder, new files are added at the bottom. For duplicate listings, the last occurrence wins.</p>
        <p className={styles.note}>Choose up to 20 original IMS CSVs and 5 million rows per batch.</p>
        {fileError && <p className={styles.error} role="alert">{fileError}</p>}
      </details>
  );
}
