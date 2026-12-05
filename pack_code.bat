@echo off
setlocal
cd /d "%~dp0"

echo ======================================================================
echo   A_DB Codebase Packager (Repomix)
echo ======================================================================

call npx repomix
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] Repomix failed with exit code %ERRORLEVEL%.
    if not defined NO_PAUSE pause
    exit /b %ERRORLEVEL%
)

python -c "import os, subprocess; from pathlib import Path; out = Path('repomix-full-codebase.xml'); st = Path('STATUS.md'); st_txt = st.read_text(encoding='utf-8').strip() if st.exists() else '(STATUS.md not found)'; p = subprocess.run(['git', 'log', '-n', '5', '--oneline'], capture_output=True, text=True, encoding='utf-8', errors='replace'); git_txt = p.stdout.strip() if (p.returncode == 0 and p.stdout.strip()) else '(no git commits)'; header = '<project_handoff>\n<status_md>\n' + st_txt + '\n</status_md>\n<recent_git_log>\n' + git_txt + '\n</recent_git_log>\n</project_handoff>\n\n'; body = out.read_text(encoding='utf-8'); tmp = out.with_suffix('.xml.tmp'); tmp.write_text(header + body, encoding='utf-8', newline='\n'); os.replace(tmp, out)"
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] Failed to prepend STATUS.md header with exit code %ERRORLEVEL%.
    if not defined NO_PAUSE pause
    exit /b %ERRORLEVEL%
)

echo ======================================================================
echo   [SUCCESS] Packed with STATUS.md and git log: repomix-full-codebase.xml
echo ======================================================================
if not defined NO_PAUSE pause
