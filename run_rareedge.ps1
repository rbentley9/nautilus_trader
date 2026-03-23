# RareEdge Trading Node launcher
# Clears PYTHONPATH to prevent fork source from shadowing compiled NautilusTrader,
# then launches the node with the fork root appended (for rareedge package).
#
# Usage:
#   .\run_rareedge.ps1                   # paper trading, both strategies
#   .\run_rareedge.ps1 -Mode momentum   # paper, momentum only
#
# Required env vars: ALPACA_API_KEY, ALPACA_API_SECRET

param(
    [string]$Mode = "both"
)

$env:STRATEGY_MODE = $Mode
$env:ALPACA_PAPER = "true"

# Prevent fork source from shadowing compiled NT
$savedPythonPath = $env:PYTHONPATH
$env:PYTHONPATH = ""

$forkRoot = Split-Path -Parent $PSScriptRoot
if (-not $forkRoot) { $forkRoot = $PSScriptRoot }

try {
    python -c "import sys; sys.path.append(r'$forkRoot'); exec(open(r'$forkRoot\rareedge\node.py').read())"
} finally {
    $env:PYTHONPATH = $savedPythonPath
}
