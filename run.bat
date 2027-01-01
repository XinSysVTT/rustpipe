@echo off
setlocal
set "ROOT=%~dp0"
set "PATH=%ROOT%tools\jdk\bin;%ROOT%tools\mpv;%PATH%"
cd /d "%ROOT%"
start "" "%ROOT%app\target\release\newpipe-win.exe"
