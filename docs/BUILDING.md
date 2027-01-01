# Building & Portable Packaging (Windows)

`newpipe-win` can be built with either system-installed tools or a completely portable `tools/` folder inside the repo root (zero system `PATH` edits required).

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

### 2. Build `newpipe-win.exe`
```powershell
cd app
cargo build --release
```
Output: `app\target\release\newpipe-win.exe`

## Creating a Standalone Portable Release (`dist\newpipe-win\`)

To share a self-contained folder that anyone can extract and double-click without installing Java or mpv, trim the JDK with `jlink` (~45 MB instead of ~350 MB):

```powershell
jlink --add-modules java.base,java.xml,java.logging,java.naming,java.desktop,jdk.crypto.ec `
      --strip-debug --no-man-pages --no-header-files --compress=2 `
      --output dist\newpipe-win\tools\jdk
```

Then copy:
* `app\target\release\newpipe-win.exe` → `dist\newpipe-win\newpipe-win.exe`
* `extractor-sidecar\build\libs\sidecar.jar` → `dist\newpipe-win\sidecar.jar`
* `tools\mpv\` → `dist\newpipe-win\tools\mpv\`

`newpipe-win.exe` automatically discovers `sidecar.jar`, `tools\jdk\bin\java.exe`, and `tools\mpv\mpv.exe` right next to itself.
