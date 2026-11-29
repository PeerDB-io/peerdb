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
    return 'DDL capture is not installed on the source yet. PeerDB installs it if the source user can create event triggers; otherwise run this script as a superuser first.';
  }
  const by = res.installedByUser ? 'by a superuser' : 'by PeerDB';
  if (res.installedVersion < res.version) {
    return `DDL capture version ${res.installedVersion} is installed ${by}. Run this script to upgrade it to version ${res.version}.`;
  }
  return `DDL capture version ${res.installedVersion} is installed ${by}.`;
}

// Shows the script a superuser runs on the source so that DDL replication works without the
// source peer's user being a superuser.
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
        If the source user is not a superuser, have a superuser run this script
        on the source database once. PeerDB then replicates DDL as the source
        user.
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
