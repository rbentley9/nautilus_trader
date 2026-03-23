@echo off
REM RareEdge Trading Node launcher
REM Usage: run_rareedge.cmd
REM Required env vars: ALPACA_API_KEY, ALPACA_API_SECRET

if not defined ALPACA_PAPER set ALPACA_PAPER=true
if not defined STRATEGY_MODE set STRATEGY_MODE=both

set "FORK_ROOT=%~dp0"
set "OLD_PYTHONPATH=%PYTHONPATH%"
set "PYTHONPATH="

python -c "import sys; sys.path.append(r'%FORK_ROOT%'); from rareedge.node import main; main()"

set "PYTHONPATH=%OLD_PYTHONPATH%"
