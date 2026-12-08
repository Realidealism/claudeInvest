@echo off
REM Nightly archive of investor-conference decks (01:00, task \Invest\ConferenceDecks).
REM Split out of daily_update.exe on 2026-12-02: at about five minutes a deck
REM it held the nightly run for hours. Runs on system Python from source.
REM No download starts at or after --stop-at; python ends itself 30 minutes
REM later if a download hangs, because stopping this .bat leaves it running.

set PY=C:\Users\Real\AppData\Local\Programs\Python\Python312\python.exe
set LOG=C:\Claude\Invest\logs\conference_decks.log

cd /d C:\Claude\Invest
if not exist logs mkdir logs

echo [%DATE% %TIME%] conference decks --archive-due >> "%LOG%"
"%PY%" -u -m scrapers.investor_conferences --archive-due --stop-at 04:00 >> "%LOG%" 2>&1
if errorlevel 1 goto :failed
echo [%DATE% %TIME%] done >> "%LOG%"
exit /b 0

:failed
set RC=%ERRORLEVEL%
echo [%DATE% %TIME%] FAILED exit %RC% >> "%LOG%"
"%PY%" -m telegram_bot.cron_alert conference_decks_failed %RC% >> "%LOG%" 2>&1
exit /b 1
