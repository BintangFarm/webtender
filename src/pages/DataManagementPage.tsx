
import { useEffect, useState } from 'react';
import { ErrorState, LoadingState, StatusBadge } from '../components/ui/States';
import { useApiQuery } from '../hooks/useApiQuery';
import { apiClient } from '../services/api';
import type { DatasetPreviewResponse, ImportJob } from '../types/api';
import { formatBytes, formatNumber } from '../utils/format';

const HIDDEN_IMPORTS_KEY = 'opentender_hidden_imports';

export function DataManagementPage({
  onImportCompleted,
}: {
  onImportCompleted?: () => void;
}) {
  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [preview, setPreview] = useState<DatasetPreviewResponse | null>(null);
  const [mapping, setMapping] = useState<Record<string, string | null>>({});
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [activeJob, setActiveJob] = useState<ImportJob | null>(null);

  // Riwayat yang disembunyikan hanya berlaku pada browser ini.
  const [hiddenImportIds, setHiddenImportIds] = useState<string[]>(() => {
    try {
      const saved = localStorage.getItem(HIDDEN_IMPORTS_KEY);
      const parsed: unknown = saved ? JSON.parse(saved) : [];

      return Array.isArray(parsed)
        ? parsed.filter((id): id is string => typeof id === 'string')
        : [];
    } catch {
      return [];
    }
  });

  const { data, loading, error, refetch } = useApiQuery(
    () => apiClient.getImports(),
    []
  );

  useEffect(() => {
    if (
      !activeJob ||
      activeJob.status === 'completed' ||
      activeJob.status === 'failed'
    ) {
      return;
    }

    const timer = window.setInterval(async () => {
      try {
        const updated = await apiClient.getImportJob(activeJob.job_uuid);
        setActiveJob(updated);

        if (
          updated.status === 'completed' ||
          updated.status === 'failed'
        ) {
          refetch();

          if (updated.status === 'completed') {
            onImportCompleted?.();
          }
        }
      } catch {
        // Continue polling on transient error.
      }
    }, 1000);

    return () => window.clearInterval(timer);
  }, [activeJob, refetch, onImportCompleted]);

  const adminKey =
    sessionStorage.getItem('opentender_admin_key') || undefined;

  // Delete hanya menyembunyikan baris dari tampilan browser.
  // Tidak memanggil API delete, menghapus database, atau menghentikan ETL.
  const handleDeleteHistory = (job: ImportJob) => {
    const confirmed = window.confirm(
      `Sembunyikan riwayat import "${job.filename}"?\n\n` +
      'Tindakan ini hanya menyembunyikan riwayat dari browser ini. ' +
      'Data tender, award, dan proses ETL tidak akan dihapus atau dihentikan.'
    );

    if (!confirmed) return;

    const updatedIds = Array.from(
      new Set([...hiddenImportIds, job.job_uuid])
    );

    setHiddenImportIds(updatedIds);

    try {
      localStorage.setItem(
        HIDDEN_IMPORTS_KEY,
        JSON.stringify(updatedIds)
      );
    } catch {
      setActionError(
        'Riwayat berhasil disembunyikan sementara, tetapi browser tidak dapat menyimpan preferensi.'
      );
    }
  };

  // Mengembalikan semua riwayat yang sebelumnya disembunyikan.
  const handleRestoreHistory = () => {
    const confirmed = window.confirm(
      'Tampilkan kembali semua riwayat import yang disembunyikan?'
    );

    if (!confirmed) return;

    setHiddenImportIds([]);

    try {
      localStorage.removeItem(HIDDEN_IMPORTS_KEY);
    } catch {
      setActionError('Gagal menghapus preferensi riwayat tersembunyi.');
    }
  };

  const handleInspect = async () => {
    if (!selectedFile) return;

    setBusy(true);
    setActionError(null);

    try {
      const res = await apiClient.previewDataset(selectedFile, adminKey);
      setPreview(res);
      setMapping(res.suggested_mapping);
    } catch (err) {
      setActionError(
        err instanceof Error ? err.message : 'Preview failed'
      );
    } finally {
      setBusy(false);
    }
  };

  const handleStartImport = async () => {
    if (!selectedFile && !preview?.saved_raw_path) return;

    setBusy(true);
    setActionError(null);

    try {
      const job = await apiClient.startImport(
        preview?.saved_raw_path
          ? {
            rawFilename: preview.saved_raw_path,
            columnMapping: mapping,
          }
          : {
            file: selectedFile || undefined,
            columnMapping: mapping,
          },
        adminKey
      );

      setActiveJob(job);
      refetch();
    } catch (err) {
      setActionError(
        err instanceof Error ? err.message : 'Import start failed'
      );
    } finally {
      setBusy(false);
    }
  };

  // Menyaring hanya tampilan Import History.
  const visibleImports = (data?.items || []).filter(
    (job) => !hiddenImportIds.includes(job.job_uuid)
  );

  return (
    <div>
      {actionError && <ErrorState error={actionError} />}

      {/* UPLOAD & SCHEMA INSPECTION */}
      <div className="ot-card" style={{ marginBottom: 16 }}>
        <div className="ot-card-header">
          <div>
            <h2 className="ot-card-title">
              1. Upload & Schema Inspection
            </h2>

            <div className="ot-card-sub">
              Supported formats: CSV, CSV.GZ, ZIP, TAR.GZ.
              Files are streamed in chunks without loading everything into RAM.
            </div>
          </div>
        </div>

        <div
          style={{
            display: 'flex',
            gap: 10,
            flexWrap: 'wrap',
            alignItems: 'center',
          }}
        >
          <input
            type="file"
            accept=".csv,.gz,.zip,.tgz"
            onChange={(e) => {
              setSelectedFile(e.target.files?.[0] || null);
              setPreview(null);
              setMapping({});
            }}
          />

          <button
            type="button"
            className="ot-btn"
            disabled={!selectedFile || busy}
            onClick={handleInspect}
          >
            {busy ? 'Inspecting...' : 'Inspect Schema & Preview'}
          </button>

          <button
            type="button"
            className="ot-btn ot-btn-primary"
            disabled={(!selectedFile && !preview) || busy}
            onClick={handleStartImport}
          >
            Start ETL Import
          </button>
        </div>
      </div>

      {/* ACTIVE ETL JOB */}
      {activeJob && (
        <div className="ot-card" style={{ marginBottom: 16 }}>
          <div className="ot-card-header">
            <div>
              <h2 className="ot-card-title">
                Active ETL Job: {activeJob.filename}
              </h2>

              <div className="ot-card-sub">
                Stage: <code>{activeJob.stage}</code> ·
                Progress: {activeJob.progress_pct}%
              </div>
            </div>

            <StatusBadge status={activeJob.status} />
          </div>

          <div
            className="ot-progress-track"
            style={{ marginBottom: 12 }}
          >
            <div
              className="ot-progress-fill"
              style={{ width: `${activeJob.progress_pct}%` }}
            />
          </div>

          <div
            style={{
              display: 'flex',
              gap: 20,
              flexWrap: 'wrap',
              fontSize: 13,
            }}
          >
            <span>
              Rows Processed:{' '}
              <strong>{formatNumber(activeJob.total_rows)}</strong>
            </span>

            <span>
              Valid:{' '}
              <strong>{formatNumber(activeJob.valid_rows)}</strong>
            </span>

            <span>
              Invalid Flagged:{' '}
              <strong>{formatNumber(activeJob.invalid_rows)}</strong>
            </span>

            <span>
              Duplicates:{' '}
              <strong>{formatNumber(activeJob.duplicate_rows)}</strong>
            </span>

            <span>
              Inserted Tenders:{' '}
              <strong>{formatNumber(activeJob.inserted_tenders)}</strong>
            </span>

            <span>
              Inserted Awards:{' '}
              <strong>{formatNumber(activeJob.inserted_awards)}</strong>
            </span>
          </div>

          {activeJob.error_log && (
            <div
              className="ot-banner ot-banner-red"
              style={{ marginTop: 12, marginBottom: 0 }}
            >
              <span className="ot-mono">{activeJob.error_log}</span>
            </div>
          )}
        </div>
      )}

      {/* SCHEMA PREVIEW */}
      {preview && (
        <div className="ot-card" style={{ marginBottom: 16 }}>
          <div className="ot-card-header">
            <div>
              <h2 className="ot-card-title">
                2. Detected Schema Mapping ({preview.filename})
              </h2>

              <div className="ot-card-sub">
                Format: {preview.file_format} ·
                Size: {formatBytes(preview.file_size_bytes)} ·
                Reader: {preview.engine_note}
              </div>
            </div>
          </div>

          <div className="ot-grid-3">
            {Object.keys(preview.suggested_mapping).map(
              (canonicalKey) => (
                <div key={canonicalKey} className="ot-field">
                  <label>{canonicalKey}</label>

                  <select
                    className="ot-select"
                    value={mapping[canonicalKey] || ''}
                    onChange={(e) =>
                      setMapping((prev) => ({
                        ...prev,
                        [canonicalKey]: e.target.value || null,
                      }))
                    }
                  >
                    <option value="">(Unmapped)</option>

                    {preview.columns.map((col) => (
                      <option key={col} value={col}>
                        {col} ({preview.inferred_types[col] || 'string'})
                      </option>
                    ))}
                  </select>
                </div>
              )
            )}
          </div>

          <div
            className="ot-table-wrap"
            style={{ marginTop: 12 }}
          >
            <table className="ot-table">
              <thead>
                <tr>
                  {preview.columns.slice(0, 8).map((column) => (
                    <th key={column}>{column}</th>
                  ))}
                </tr>
              </thead>

              <tbody>
                {preview.sample_rows.slice(0, 5).map((row, idx) => (
                  <tr key={idx}>
                    {preview.columns.slice(0, 8).map((column) => (
                      <td key={column}>{row[column] || '—'}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* IMPORT HISTORY */}
      <div className="ot-card">
        <div className="ot-card-header">
          <h2 className="ot-card-title">Import History</h2>

          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            {hiddenImportIds.length > 0 && (
              <button
                type="button"
                className="ot-btn"
                onClick={handleRestoreHistory}
              >
                Restore Hidden ({hiddenImportIds.length})
              </button>
            )}

            <button
              type="button"
              className="ot-btn"
              onClick={refetch}
            >
              Refresh
            </button>
          </div>
        </div>

        {loading && !data ? (
          <LoadingState message="Loading import history..." />
        ) : error ? (
          <ErrorState error={error} onRetry={refetch} />
        ) : (
          <div className="ot-table-wrap">
            <table className="ot-table">

              <thead>
                <tr>
                  <th>Filename</th>
                  <th>Format</th>
                  <th>Status</th>
                  <th>Stage</th>
                  <th>Progress</th>
                  <th className="ot-num">Rows</th>
                  <th className="ot-num">Tenders</th>
                  <th className="ot-num">Awards</th>
                  <th>Processed Output</th>
                  <th>Actions</th>
                </tr>
              </thead>

              <tbody>
                {visibleImports.length === 0 ? (
                  <tr>
                    <td
                      colSpan={10}
                      style={{
                        textAlign: 'center',
                        padding: 24,
                        color: 'var(--slate-500)',
                      }}
                    >
                      No visible import histories.
                    </td>
                  </tr>
                ) : (
                  visibleImports.map((job) => {
                    const latestProgress =
                      activeJob?.job_uuid === job.job_uuid
                        ? activeJob.progress_pct
                        : job.progress_pct;

                    const progressValue = Number(latestProgress ?? 0);

                    const progress = Number.isFinite(progressValue)
                      ? Math.min(100, Math.max(0, progressValue))
                      : 0;

                    return (
                      <tr key={job.job_uuid}>
                        <td style={{ fontWeight: 600 }}>
                          {job.filename}
                        </td>

                        <td>{job.file_format}</td>

                        <td>
                          <StatusBadge status={job.status} />
                        </td>

                        <td className="ot-mono">
                          {job.stage}
                        </td>

                        {/* PROGRESS PERCENTAGE */}
                        <td>
                          <div style={{ minWidth: 115, maxWidth: 155 }}>
                            <div
                              style={{
                                display: 'flex',
                                justifyContent: 'space-between',
                                fontSize: 12,
                                fontWeight: 700,
                                marginBottom: 6,
                              }}
                            >
                              <span>{progress}%</span>
                            </div>

                            <div
                              className="ot-progress-track"
                              style={{
                                height: 8,
                                overflow: 'hidden',
                                borderRadius: 20,
                              }}
                              role="progressbar"
                              aria-valuenow={progress}
                              aria-valuemin={0}
                              aria-valuemax={100}
                              aria-label={`Import progress ${progress}%`}
                            >
                              <div
                                className="ot-progress-fill"
                                style={{
                                  width: `${progress}%`,
                                  height: '100%',
                                  transition: 'width 0.3s ease',
                                }}
                              />
                            </div>
                          </div>
                        </td>

                        <td className="ot-num">
                          {formatNumber(job.total_rows)}
                        </td>

                        <td className="ot-num">
                          {formatNumber(job.inserted_tenders)}
                        </td>

                        <td className="ot-num">
                          {formatNumber(job.inserted_awards)}
                        </td>

                        <td className="ot-mono">
                          {job.parquet_path || '—'}
                        </td>

                        <td>
                          <button
                            type="button"
                            className="ot-btn"
                            onClick={() => handleDeleteHistory(job)}
                            title="Hide history only; does not stop ETL or delete data"
                            style={{
                              color: '#dc2626',
                              borderColor: '#fecaca',
                              background: '#fff',
                              padding: '6px 12px',
                              fontSize: 12,
                            }}
                          >
                            <span aria-hidden="true">🗑 </span>
                            Delete
                          </button>
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>

            </table>
          </div>
        )}

        <div
          style={{
            marginTop: 12,
            fontSize: 12,
            color: 'var(--slate-500)',
          }}
        >
          Delete hanya menyembunyikan riwayat pada browser ini.
          Data PostgreSQL dan proses ETL tidak terpengaruh.
        </div>
      </div>
    </div>
  );
}
