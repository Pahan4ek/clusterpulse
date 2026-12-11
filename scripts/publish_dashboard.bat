@echo off
chcp 65001 >nul
cd /d "%~dp0.."
rem Export live.db and push the numbers to the dashboard-data branch (GitHub Pages picks them up).
rem Touches nothing in the working tree. Add --dry-run to check without pushing.
python tools\publish_dashboard.py %*
pause
