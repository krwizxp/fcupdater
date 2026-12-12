$ErrorActionPreference='Stop'
Get-CimInstance Win32_OperatingSystem | Select-Object Caption,BuildNumber,OSArchitecture
foreach($key in @('SOFTWARE\Policies\Microsoft\Cryptography\Configuration\SSL\00010002','SYSTEM\CurrentControlSet\Control\Cryptography\Configuration\Local\SSL\00010002')){
 $reg=[Microsoft.Win32.Registry]::LocalMachine.OpenSubKey($key)
 if($reg -and $reg.GetValue('Functions')){Write-Host "TLS $key" $reg.GetValueKind('Functions') ($reg.GetValue('Functions') -join ',')}
 if($reg){$reg.Dispose()}
}
$ciphers=@(foreach($c in (Get-TlsCipherSuite)){foreach($v in $c){$v}})
Write-Host 'TLS effective' ($ciphers.Name -join ',')
python verify/probe.py
if($LASTEXITCODE -eq 0){'CAN_TRAIN=yes' >> $env:GITHUB_ENV}
else{'CAN_TRAIN=no' >> $env:GITHUB_ENV}
exit 0
