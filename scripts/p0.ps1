# Run from the repository root. Input and output paths are relative to the current directory.
$ErrorActionPreference = 'Stop'
$server = (Resolve-Path "$PSScriptRoot/../server").Path
Push-Location $server
try {
    & .\mvnw.cmd -q compile dependency:build-classpath "-Dmdep.outputFile=target/cp.txt"
    if ($LASTEXITCODE -ne 0) { throw "Maven failed" }
    $deps = (Get-Content -Raw -Encoding utf8 target/cp.txt).Trim()
} finally {
    Pop-Location
}
& java "-Dfile.encoding=UTF-8" -cp "$server\target\classes;$deps" com.example.server.service.ExperimentCli @args
if ($LASTEXITCODE -ne 0) { throw "Experiment failed" }
