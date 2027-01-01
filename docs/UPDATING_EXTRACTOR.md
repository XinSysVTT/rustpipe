# Updating NewPipeExtractor

YouTube frequently changes its player JS and InnerTube endpoints. Because `newpipe-win` isolates extraction inside `sidecar.jar`, fixing YouTube breakage takes less than a minute:

## Steps

1. Check the latest release tag on [TeamNewPipe/NewPipeExtractor Releases](https://github.com/TeamNewPipe/NewPipeExtractor/releases).
2. Open `extractor-sidecar/build.gradle.kts` and bump `newpipeExtractorVersion`:
   ```kotlin
   val newpipeExtractorVersion = "v0.27.3" // <-- update to latest tag
   ```
3. Rebuild `sidecar.jar`:
   ```powershell
   cd extractor-sidecar
   gradle shadowJar --no-daemon
   ```
4. Verify the new sidecar works:
   ```powershell
   java -jar build\libs\sidecar.jar ping
   java -jar build\libs\sidecar.jar search "rust"
   ```
5. Copy `extractor-sidecar\build\libs\sidecar.jar` next to `newpipe-win.exe` (overwriting the old `sidecar.jar`).

No Rust code changes or recompilation are needed!
