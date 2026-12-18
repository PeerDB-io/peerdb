'use client';
import CopyButton from '@/components/CopyButton';
import { PostgresDDLCaptureScriptResponse } from '@/grpc_generated/route';
import { Button } from '@/lib/Button';
import { CodeSnippet } from '@/lib/CodeSnippet';
import { Label } from '@/lib/Label';
import { useState } from 'react';

function installedStatus(res: PostgresDDLCaptureScriptResponse): string {
  if (res.installedVersion === undefined) {
    return 'PeerDB could not check what is installed on the source.';
  }
  if (res.installedVersion === 0) {
    return 'DDL capture is not installed on the source yet.';
  }
  if (res.installedVersion !== res.version) {
    return `DDL capture version ${res.installedVersion} is installed, and this PeerDB needs version ${res.version}. Run this script to replace it.`;
  }
  return `DDL capture version ${res.installedVersion} is installed.`;
}

// The script must be saved under this name for the command the API returns.
const scriptFile = 'peerdb_ddl_capture.sql';

function download(script: string) {
  const url = URL.createObjectURL(
    new Blob([script], { type: 'application/sql' })
  );
  const link = document.createElement('a');
  link.href = url;
  link.download = scriptFile;
  link.click();
  URL.revokeObjectURL(url);
}

// Shows the script to run on the source before the mirror is created: PeerDB never installs DDL
// capture itself.
export default function DDLCaptureScript({ peerName }: { peerName: string }) {
  const [res, setRes] = useState<PostgresDDLCaptureScriptResponse>();
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);

  const load = async () => {
    setLoading(true);
    setError('');
    try {
      const response = await fetch(
        `/api/v1/peers/postgres/ddl_capture_script?peer_name=${encodeURIComponent(peerName)}`,
        { cache: 'no-store' }
      );
      const body = await response.json();
      if (!response.ok) {
        setError(body.message ?? 'Could not load the DDL capture script.');
        return;
      }
      setRes(body as PostgresDDLCaptureScriptResponse);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  };

  return (
    <div style={{ marginTop: '1rem', marginBottom: '1rem' }}>
      <Label as='label' style={{ fontSize: 14 }}>
        Before creating the mirror, a role that can create event triggers (a
        superuser, or your provider&apos;s administrator role such as
        rds_superuser) must run this script on the source database with psql.
        PeerDB does not install DDL capture itself, and then replicates DDL as
        the source peer&apos;s user.
      </Label>
      {!res && (
        <Button
          onClick={load}
          disabled={loading}
          style={{ marginTop: '0.5rem', width: 'fit-content' }}
        >
          {loading ? 'Loading…' : 'Show DDL capture script'}
        </Button>
      )}
      {error && (
        <Label as='label' style={{ color: 'red', fontSize: 14 }}>
          {error}
        </Label>
      )}
      {res && (
        <div style={{ marginTop: '0.5rem' }}>
          <Label as='label' style={{ fontSize: 14 }}>
            {installedStatus(res)}
          </Label>
          <Label as='label' style={{ fontSize: 14 }}>
            Save the script as {scriptFile} and run this command where you saved
            it, with psql connected to the source database (add -h, -p, -d and
            -U, or set PGHOST and the like):
          </Label>
          <div style={{ display: 'flex', alignItems: 'flex-start' }}>
            <CodeSnippet
              value={res.command}
              readOnly
              rows={1}
              style={{ width: '100%', fontFamily: 'monospace', fontSize: 12 }}
            />
            <CopyButton text={res.command} />
          </div>
          <Button
            onClick={() => download(res.script)}
            style={{ marginTop: '0.5rem', width: 'fit-content' }}
          >
            Download {scriptFile}
          </Button>
          <div style={{ display: 'flex', alignItems: 'flex-start' }}>
            <CodeSnippet
              value={res.script}
              readOnly
              rows={12}
              style={{ width: '100%', fontFamily: 'monospace', fontSize: 12 }}
            />
            <CopyButton text={res.script} />
          </div>
        </div>
      )}
    </div>
  );
}
