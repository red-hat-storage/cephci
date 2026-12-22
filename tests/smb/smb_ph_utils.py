import base64
import json
import time

from cli.exceptions import OperationFailedError
from utility.log import Log

log = Log(__name__)


def run_powershell(client, ps_cmd):
    """Run a PowerShell command on a window client
    Args:
        client (obj): window client node obj
        ps_cmd (str): PowerShell command text
    """
    # EncodedCommand avoids quoting problems between the shell and PowerShell
    encoded = base64.b64encode(ps_cmd.encode("utf-16-le")).decode("ascii")
    out, _ = client.exec_command(
        cmd=f"powershell -NoProfile -NonInteractive -EncodedCommand {encoded}"
    )
    return out.strip()


def get_smb_connections(client, samba_server, smb_share=None):
    """Get SMB connections on a window client (Get-SmbConnection)
    Args:
        client (obj): window client node obj
        samba_server (str): Smb server ip
        smb_share (str): Smb share, None returns all shares
    Returns:
        list of dict with keys ServerName, ShareName, Dialect, ContinuouslyAvailable
    """
    out = run_powershell(
        client,
        f"Get-SmbConnection -ServerName '{samba_server}' -ErrorAction SilentlyContinue"
        " | Select-Object ServerName,ShareName,Dialect,ContinuouslyAvailable"
        " | ConvertTo-Json -Compress",
    )
    if not out:
        log.warning(f"No SMB connection found for {samba_server}")
        return []
    data = json.loads(out)
    # ConvertTo-Json gives an object for one row and a list for several
    connections = [data] if isinstance(data, dict) else data
    if smb_share:
        connections = [
            c
            for c in connections
            if str(c.get("ShareName", "")).lower() == smb_share.lower()
        ]
    return connections


def hold_file_open(client, mount_point, file_name, hold_seconds=300, timeout=60):
    """Open a file on the mounted share and keep the handle open
    Args:
        client (obj): window client node obj
        mount_point (str): mount point, for example Z:
        file_name (str): file to create on the share
        hold_seconds (int): max seconds the handle is kept open
        timeout (int): max seconds to wait for the handle to be open
    """
    path = f"{mount_point}\\{file_name}"
    status = f"ph_{file_name}.status"
    stop = f"ph_{file_name}.stop"

    # Runs in the background: the handle only lives as long as this process
    holder = f"""
$ErrorActionPreference = 'Stop'
$s = Join-Path $env:TEMP '{status}'
$stop = Join-Path $env:TEMP '{stop}'
$f = $null
try {{
  $f = [System.IO.File]::Open('{path}','CreateNew','ReadWrite','None')
  $b = [byte[]](1..255)
  $f.Write($b,0,$b.Length)
  $f.Flush($true)
  Set-Content $s 'READY'
  $end = (Get-Date).AddSeconds({hold_seconds})
  while ((Get-Date) -lt $end -and -not (Test-Path $stop)) {{ Start-Sleep -Seconds 1 }}
}} catch {{
  Set-Content $s ('ERROR ' + $_.Exception.Message)
}} finally {{
  if ($f) {{ $f.Close(); Remove-Item '{path}' -ErrorAction SilentlyContinue }}
  Remove-Item $stop -ErrorAction SilentlyContinue
  if ((Get-Content $s -ErrorAction SilentlyContinue) -eq 'READY') {{ Set-Content $s 'CLOSED' }}
}}
"""
    encoded = base64.b64encode(holder.encode("utf-16-le")).decode("ascii")
    run_powershell(
        client,
        f"Remove-Item (Join-Path $env:TEMP '{status}'),"
        f"(Join-Path $env:TEMP '{stop}') -ErrorAction SilentlyContinue",
    )
    run_powershell(
        client,
        "Start-Process powershell -WindowStyle Hidden -ArgumentList "
        f"'-NoProfile','-NonInteractive','-EncodedCommand','{encoded}'",
    )

    end = time.time() + timeout
    state = ""
    while time.time() < end:
        state = run_powershell(
            client,
            f"Get-Content (Join-Path $env:TEMP '{status}') -ErrorAction SilentlyContinue",
        )
        if state.startswith(("READY", "ERROR")):
            break
        time.sleep(2)
    log.info(f"{path} holder status: {state}")
    if state != "READY":
        raise OperationFailedError(f"File {path} is not held open: {state}")


def close_held_file(client, file_name, timeout=30):
    """Close the handle opened by hold_file_open and remove the file
    Cleanup only: logs a warning and does not raise, so it can't hide the
    error that caused the cleanup
    Args:
        client (obj): window client node obj
        file_name (str): file name used in hold_file_open
        timeout (int): max seconds to wait for the handle to be closed
    """
    status = f"ph_{file_name}.status"
    stop = f"ph_{file_name}.stop"
    try:
        run_powershell(
            client, f"New-Item (Join-Path $env:TEMP '{stop}') -Force | Out-Null"
        )
        end = time.time() + timeout
        state = "READY"
        while time.time() < end:
            state = run_powershell(
                client,
                f"Get-Content (Join-Path $env:TEMP '{status}') -ErrorAction SilentlyContinue",
            )
            if state != "READY":
                break
            time.sleep(2)
        if state == "READY":
            log.warning(f"Handle for {file_name} was not closed within {timeout}s")
    except Exception as e:
        log.warning(f"Could not close {file_name}: {e}")
