$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$false
$group='SOFTWARE\Policies\Microsoft\Cryptography\Configuration\SSL\00010002'
$local='SYSTEM\CurrentControlSet\Control\Cryptography\Configuration\Local\SSL\00010002'
$suite='TLS_RSA_WITH_AES_128_GCM_SHA256'
function Read-TlsValue([string]$path){
    $k=[Microsoft.Win32.Registry]::LocalMachine.OpenSubKey($path)
    try{
        if(!$k -or !$k.GetValue('Functions')){throw 'Missing Windows configuration'}
        return @{Path=$path;Value=$k.GetValue('Functions');Kind=$k.GetValueKind('Functions')}
    }finally{if($k){$k.Dispose()}}
}
function Write-TlsValue($snap,$data){
    $k=[Microsoft.Win32.Registry]::LocalMachine.OpenSubKey($snap.Path,$true)
    try{$k.SetValue('Functions',$data,$snap.Kind)}finally{if($k){$k.Dispose()}}
}
function Read-EffectiveOrder{
    $ciphers=@(foreach($c in (Get-TlsCipherSuite)){foreach($v in $c){$v}})
    return @($ciphers.Name)
}
function Invoke-StrictProbe([string]$phase){
    $lines=@(python verify/probe.py $phase)
    $script:result=$LASTEXITCODE
    foreach($line in $lines){ Write-Host $line }
    $script:report=$lines -join "`n"
}
if($env:GITHUB_ACTIONS -ne "true" -or $env:RUNNER_ENVIRONMENT -ne "github-hosted" -or $env:GITHUB_REF -ne 'refs/heads/verify/native-20261212-kr' -or $env:GITHUB_REPOSITORY -ne 'krwizxp/fcupdater'){throw 'Unexpected runner'}
Get-CimInstance Win32_OperatingSystem | Select-Object Caption,BuildNumber,OSArchitecture
$pol=Read-TlsValue $group
$loc=Read-TlsValue $local
$before=@(Read-EffectiveOrder)
foreach($snap in @($pol,$loc)){Write-Host 'TLS' $snap.Path $snap.Kind ($snap.Value -join ',')}
Write-Host 'TLS effective' ($before -join ',')
Invoke-StrictProbe initial
$original=$result
$mutating=$false
$failures=@()
try{
 if($original -ne 0){
    if($original -ne 1 -or $report -notmatch 'nfl.opinet.co.kr [01] 12175' -or $report -notmatch 'www.opinet.co.kr [01] 0' -or $report -notmatch 'SSLV3_ALERT_HANDSHAKE_FAILURE' -or $report -notmatch "AES128-GCM-SHA256 \('AES128-GCM-SHA256'" -or $before -contains $suite -or $loc.Value -notcontains $suite -or (($pol.Value -join ',') -cne ($before -join ','))){throw 'Preflight did not justify compatibility change'}
    $mutating=$true
    if($pol.Kind -eq 'String'){Write-TlsValue $pol ($pol.Value+','+$suite)}
    elseif($pol.Kind -eq 'MultiString'){Write-TlsValue $pol ([string[]]($pol.Value+@($suite)))}
    else{throw 'Unexpected policy type'}
    Enable-TlsCipherSuite -Name $suite -Position 4294967295
    $now=@(Read-EffectiveOrder)
    Write-Host 'TLS scoped' ($now -join ',')
    if(($now -join ',') -cne (($before+@($suite)) -join ',')){throw 'Effective order mismatch'}
    Invoke-StrictProbe restore
    if($result -ne 0){throw 'Strict compatibility preflight failed'}
 }
 python verify/xlsx.py
 if($LASTEXITCODE -ne 0){throw 'Native comparison failed'}
}finally{
 if($mutating){
    try{Disable-TlsCipherSuite -Name $suite}catch{$failures+=$_.Exception.Message}
    foreach($snap in @($pol,$loc)){
        try{Write-TlsValue $snap $snap.Value}catch{$failures+=$_.Exception.Message}
    }
 }
 foreach($snap in @($pol,$loc)){
    try{
        $read=Read-TlsValue $snap.Path
        if($read.Kind -ne $snap.Kind -or ($read.Value -join '|') -cne ($snap.Value -join '|')){$failures+='Registry mismatch'}
    }catch{$failures+=$_.Exception.Message}
 }
 if((@(Read-EffectiveOrder) -join ',') -cne ($before -join ',')){$failures+='Effective order mismatch'}
 Write-Host 'RESTORE registry and effective order failures' $failures.Count
 Invoke-StrictProbe restore
 if($result -ne $original -or ($original -eq 1 -and $report -notmatch 'nfl.opinet.co.kr [01] 12175')){$failures+='Unexpected final preflight'}
 if(Test-Path "$env:RUNNER_TEMP/restore.exe"){
    python verify/after.py $original
    if($LASTEXITCODE -ne 0){$failures+='Product restoration failed'}
 }else{$failures+='No release artifact'}
 if($failures.Count){throw ($failures -join ',')}
 Write-Host 'RESTORE verified'
}
exit 0
