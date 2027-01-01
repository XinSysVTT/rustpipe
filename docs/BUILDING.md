# Building & Portable Packaging (Windows)

`RustPipe` can be built with either system-installed tools or a completely portable `tools/` folder inside the repo root (zero system `PATH` edits required).

## Prerequisites

* **Rust** (stable, `x86_64-pc-windows-gnu` or `msvc`)
* **MinGW-w64** (`gcc.exe`, needed if using the GNU target to compile bundled `sqlite3.c`)
* **JDK 17** (Temurin 17 recommended)
* **Gradle 8.x**
* **mpv** (`mpv.exe` from [mpv-winbuild](https://github.com/zhongfly/mpv-winbuild/releases))

### Option A: Install via `winget`
```powershell
winget install Rustlang.Rustup
winget install EclipseAdoptium.Temurin.17.JDK
winget install Gradle.Gradle
winget install shinchiro.mpv
```

### Option B: Portable `tools/` layout
Place portable archives under `tools\`:
```text
tools/
├── jdk/       (Temurin 17 JDK)
├── gradle/    (Gradle 8.x)
├── rustup/    (RUSTUP_HOME)
├── cargo/     (CARGO_HOME)
├── mingw/     (winlibs MinGW-w64)
└── mpv/       (mpv.exe + DLLs)
```

## Build Steps

### 1. Build `sidecar.jar`
```powershell
cd extractor-sidecar
gradle shadowJar --no-daemon
```
Output: `extractor-sidecar\build\libs\sidecar.jar`

### 2. Build `rustpipe.exe`
```powershell
cd app
cargo build --release
```
Output: `app\target\release\rustpipe.exe`

## Creating a Standalone Portable Release (`dist\rustpipe\`)

To share a self-contained folder that anyone can extract and double-click without installing Java or mpv, trim the JDK with `jlink` (~45 MB instead of ~350 MB):

```powershell
jlink --add-modules java.base,java.xml,java.logging,java.naming,java.desktop,jdk.crypto.ec `
      --strip-debug --no-man-pages --no-header-files --compress=2 `
      --output dist\rustpipe\tools\jdk
```

Then copy:
* `app\target\release\rustpipe.exe` → `dist\rustpipe\rustpipe.exe`
* `extractor-sidecar\build\libs\sidecar.jar` → `dist\rustpipe\sidecar.jar`
* `tools\mpv\` → `dist\rustpipe\tools\mpv\`

`rustpipe.exe` automatically discovers `sidecar.jar`, `tools\jdk\bin\java.exe`, and `tools\mpv\mpv.exe` right next to itself.
