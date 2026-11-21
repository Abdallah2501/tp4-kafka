param(
    [ValidateSet('install','zk','broker','producer','consumer','app')]
    [string]$Action='install',
    [int]$Port=9092
)
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$java = if ($env:JAVA_HOME) { "$env:JAVA_HOME\bin\java.exe" }
        elseif (Test-Path "$HOME\.jdks\ms-17.0.19\bin\java.exe") { "$HOME\.jdks\ms-17.0.19\bin\java.exe" }
        else { 'java' }
$k='kafka_2.13-3.9.1'
if ($Action -eq 'install') {
    $url="https://archive.apache.org/dist/kafka/3.9.1/$k.tgz"
    if (!(Test-Path "$k.tgz.sha512")) { curl.exe -fSL "$url.sha512" -o "$k.tgz.sha512" }
    if (!(Test-Path "$k.tgz") -or (Get-Item "$k.tgz").Length -lt 122110298) {
        curl.exe -fSL -C - $url -o "$k.tgz"
        if ($LASTEXITCODE) { throw 'Téléchargement incomplet' }
    }
    $expected=((Get-Content "$k.tgz.sha512" -Raw).Split(':')[-1] -replace '\s','')
    if ((Get-FileHash "$k.tgz" -Algorithm SHA512).Hash -ne $expected) { throw 'SHA-512 incorrect' }
    tar.exe -xzf "$k.tgz"
    if ($LASTEXITCODE) { throw 'Extraction impossible' }
    Write-Host "Kafka extrait dans $k (SHA-512 vérifié)"
    return
}
if ($Action -eq 'app') {
    & $java -jar target/visites-1.0.jar
    return
}
New-Item -ItemType Directory -Force .run | Out-Null
$common=@('-Xmx512m','-Dkafka.logs.dir=.run',"-Dlog4j.configuration=file:./$k/config/log4j.properties",'-cp',"$k/libs/*")
$server="127.0.0.1:$Port"
switch ($Action) {
    'zk' {
        @('dataDir=.run/zk','clientPort=2181','clientPortAddress=127.0.0.1','admin.enableServer=false') | Set-Content .run/zk.properties -Encoding ascii
        & $java @common org.apache.zookeeper.server.quorum.QuorumPeerMain .run/zk.properties
    }
    'broker' {
        & $java @common kafka.Kafka "$k/config/server.properties" --override "listeners=PLAINTEXT://$server" --override "advertised.listeners=PLAINTEXT://$server" --override log.dirs=.run/broker --override zookeeper.connect=127.0.0.1:2181
    }
    'producer' { & $java @common kafka.tools.ConsoleProducer --bootstrap-server $server --topic test-tp4 }
    'consumer' { & $java @common org.apache.kafka.tools.consumer.ConsoleConsumer --bootstrap-server $server --topic test-tp4 --from-beginning }
}
