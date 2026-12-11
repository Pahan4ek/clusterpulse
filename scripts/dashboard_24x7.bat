@echo off
chcp 65001 >nul
cd /d "%~dp0.."
rem Dashboard 24/7: export + push every 30 min, next to scorer_24x7.bat. Log in logs\dashboard.log.
if not exist logs mkdir logs
:loop
echo [%date% %time%] publish>> logs\dashboard.log
python -u tools\publish_dashboard.py >> logs\dashboard.log 2>&1
timeout /t 1800 /nobreak >nul
goto loop
