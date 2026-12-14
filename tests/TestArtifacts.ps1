function Assert-QuantaArtifactPath {
    param([string] $Path, [switch] $AllowMissing)
    for ($directory = [IO.DirectoryInfo]::new($Path); $null -ne $directory; $directory = $directory.Parent) {
        try {
            $attributes = [IO.File]::GetAttributes($directory.FullName)
        } catch [IO.FileNotFoundException], [IO.DirectoryNotFoundException] {
            if ($AllowMissing) { continue }
            throw
        }
        if ($attributes -band [IO.FileAttributes]::ReparsePoint) {
            throw "Refusing to traverse a link or reparse point '$($directory.FullName)'."
        }
    }
}

function Remove-QuantaArtifactRun {
    param([string] $RunDirectory, [string] $ArtifactRoot, [string] $Owner)

    $target = [IO.Path]::GetFullPath($RunDirectory)
    $parent = [IO.Path]::GetDirectoryName($target)
    if ($parent -cne $ArtifactRoot) { throw "Refusing to clean a directory outside '$ArtifactRoot': '$target'." }
    Assert-QuantaArtifactPath $target
    $marker = Join-Path $target '.quanta-artifact-owner'
    if (([IO.File]::GetAttributes($marker) -band [IO.FileAttributes]::ReparsePoint) -or
        [IO.File]::ReadAllText($marker) -cne $Owner) { throw "Ownership marker does not match '$target'." }

    $directories = [Collections.Generic.Stack[string]]::new()
    $directories.Push($target)
    while ($directories.Count) {
        $directory = $directories.Pop()
        if ([IO.File]::GetAttributes($directory) -band [IO.FileAttributes]::ReparsePoint) {
            throw "Refusing to traverse a link or reparse point '$directory'."
        }
        foreach ($entry in [IO.Directory]::EnumerateFileSystemEntries($directory)) {
            $attributes = [IO.File]::GetAttributes($entry)
            if ($attributes -band [IO.FileAttributes]::ReparsePoint) {
                throw "Refusing to traverse a link or reparse point '$entry'."
            }
            if ($attributes -band [IO.FileAttributes]::Directory) { $directories.Push($entry) }
        }
    }
    Remove-Item -LiteralPath $target -Recurse -Force -ErrorAction Stop
}

function Invoke-QuantaArtifactRun {
    param([string] $Name, [scriptblock] $Run)

    $repoRoot = Split-Path -Parent $PSScriptRoot
    $artifactRoot = if ([string]::IsNullOrWhiteSpace($env:QUANTACANDLE_ARTIFACT_ROOT)) {
        Join-Path $repoRoot 'test-artifacts'
    } else {
        [IO.Path]::GetFullPath($env:QUANTACANDLE_ARTIFACT_ROOT, $repoRoot)
    }
    $artifactRoot = [IO.Path]::TrimEndingDirectorySeparator([IO.Path]::GetFullPath($artifactRoot))
    $owner = [guid]::NewGuid().ToString('N')
    $runName = '{0}-{1}-{2}' -f $Name, [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfff'), $owner.Substring(0, 12)
    $artifactRun = Join-Path $artifactRoot $runName
    $projectTemp = Join-Path $artifactRun 'temp'
    $owned = $false
    $previous = @{}
    $runError = $null
    $keep = $env:QUANTACANDLE_KEEP_ARTIFACTS -eq '1'

    try {
        try {
            Assert-QuantaArtifactPath $artifactRoot -AllowMissing
            $null = [IO.Directory]::CreateDirectory($artifactRoot)
            Assert-QuantaArtifactPath $artifactRoot
            $null = New-Item -Path $artifactRun -ItemType Directory -ErrorAction Stop
            Assert-QuantaArtifactPath $artifactRun
            $marker = Join-Path $artifactRun '.quanta-artifact-owner'
            $stream = [IO.FileStream]::new($marker, [IO.FileMode]::CreateNew)
            try { $stream.Write([Text.Encoding]::UTF8.GetBytes($owner)) } finally { $stream.Dispose() }
            $owned = $true
            $null = [IO.Directory]::CreateDirectory($projectTemp)
        } catch {
            throw "Cannot create the QuantaCandle artifact directory '$artifactRun'. $_"
        }

        Write-Host "QuantaCandle artifacts $artifactRun"
        $locations = @{
            QUANTACANDLE_ARTIFACT_RUN = $artifactRun
            TEMP = $projectTemp
            TMP = $projectTemp
            TMPDIR = $projectTemp
        }
        foreach ($variable in $locations.Keys) {
            $previous[$variable] = [Environment]::GetEnvironmentVariable($variable, 'Process')
            [Environment]::SetEnvironmentVariable($variable, $locations[$variable], 'Process')
        }
        & $Run $artifactRun
    } catch {
        $runError = $_
        throw
    } finally {
        foreach ($variable in $previous.Keys) {
            if ($null -eq $previous[$variable]) {
                Remove-Item -LiteralPath "Env:$variable" -ErrorAction SilentlyContinue
            } else {
                [Environment]::SetEnvironmentVariable($variable, $previous[$variable], 'Process')
            }
        }
        if ($owned -and -not $keep) {
            try { Remove-QuantaArtifactRun $artifactRun $artifactRoot $owner }
            catch {
                $message = "Cannot clean QuantaCandle artifact directory '$artifactRun'. $_"
                if ($null -eq $runError) { throw $message }
                [Console]::Error.WriteLine($message)
            }
        }
    }
}

function New-QuantaArtifactDirectory {
    param([string] $RunDirectory, [string] $Prefix)
    [IO.Directory]::CreateDirectory((Join-Path $RunDirectory ($Prefix + [guid]::NewGuid().ToString('N').Substring(0, 8)))).FullName
}
