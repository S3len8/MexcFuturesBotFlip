@echo off
setlocal
cd /d "%~dp0"
title CryptoBot Dashboard
python web_dashboard.py
if errorlevel 1 (
    echo.
    echo Dashboard failed to start. Check the error above.
    pause
)
