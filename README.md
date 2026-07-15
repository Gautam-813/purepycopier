# Pure Python MT5 Copier

Standalone pure Python trade copier using the `MetaTrader5` Python package.

This folder does not modify the existing EA-based copier. It provides a new
manager that:

- keeps Single Master and Multiple Masters GUI modes
- detects installed/running MT5 terminals
- starts one Python worker process per selected terminal
- polls master positions directly through MetaTrader5
- sends slave open, close, and partial-close orders through MetaTrader5
- stores master-to-slave ticket mappings in SQLite

## Important Environment Note

`MetaTrader5` must import cleanly in the Python environment that runs this
manager. If you see a NumPy 2.x compatibility error, use a Python environment
with:

```powershell
pip install "numpy<2" MetaTrader5
```

## Run

```powershell
cd pure_python_copier
python main.py
```

Then open:

```text
http://127.0.0.1:<your selected port>/
```

When the manager starts, it asks which port to use. Press Enter to use the
default `8766`, or type another port such as `8770`.

## Usage

1. Start the MT5 terminals and log into the accounts.
2. Run `python main.py`.
3. Click `Refresh`.
4. Choose either `Single Master` or `Multiple Masters`.
5. Select master terminal(s) and one slave terminal.
6. Set direction, lot mode, open/close poll intervals, spread/slippage, and symbol mappings.
   Single Master mode shows one mapping pair. Multiple Masters mode shows one
   mapping pair for each master slot.
7. Click `Save Config`.
8. Click `Start Core`.

No EA install is required.

## Optional Fast Close Service

For faster mass-closing, compile and run `MT5AsyncCloseService.mq5` as an MT5
Service on the slave terminal. The Python copier remains the manager, but close
batches are sent to the service through Common Files so the service can call
`OrderSendAsync()` inside MT5.

Setup:

1. Open the slave terminal's MetaEditor.
2. Copy `MT5AsyncCloseService.mq5` into `MQL5\Services`.
3. Compile it.
4. In MT5 Navigator, open `Services`.
5. Start `MT5AsyncCloseService`.
6. Keep Algo Trading enabled.

If the service is not running, the copier automatically falls back to Python
bulk close.

## Scope

- Hedging accounts are the intended first target.
- Market positions only.
- Open, close, and partial close are supported.
- Close handling uses a separate faster poll interval from open handling.
- Close orders are dispatched through a non-blocking close queue, batched per
  slave terminal, optionally accelerated by the MT5 async close service, and
  retried if the slave position remains open.
- SL/TP copying is not included in this first version.
- Fast polling is used, with recent deal-history scaffolding left in the worker
  for future expansion.
