$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'TestArtifacts.ps1')
$testArguments = $args
$solution = Join-Path $PSScriptRoot '../src/QuantaCandle.slnx'
Invoke-QuantaArtifactRun 'solution-tests' {
    param($artifactRun)
    $results = if (-not ($testArguments -match '^--results-directory(?:=|$)')) {
        $resultsDir = if ($testArguments -match '^(?:--logger|-l|--collect|--blame(?:-crash|-hang)?)(?:=|$)') {
            $artifactRun + '-reports'
        } else {
            Join-Path $artifactRun 'results'
        }
        @('--results-directory', $resultsDir)
    }
    dotnet test $solution --disable-build-servers @results @testArguments
    if ($LASTEXITCODE -ne 0) { throw "dotnet test exited with code $LASTEXITCODE." }
}
