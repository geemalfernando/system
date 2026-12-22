# Lion Car Sale Manager

[![CI](https://github.com/geemalfernando/system/actions/workflows/ci.yml/badge.svg)](https://github.com/geemalfernando/system/actions/workflows/ci.yml)

A small business app for a used-car dealer. It tracks vehicles from shipping to stock to sale, records expenses and documents for each vehicle, prints sale receipts, and keeps track of the tax owed on each sale. It runs as a Flask web app, as a macOS desktop app, or as a simple command-line tool.

Live demo: https://system-five-zeta.vercel.app

## Features

- **Vehicles:** add vehicles, follow them through shipping, inventory and sold, and move them into inventory when they arrive.
- **Expenses and documents:** add expenses to a vehicle with an optional receipt scan, and upload other documents (PDF or image).
- **Sales and receipts:** sell a vehicle, record the price and tax rate, and open a printable receipt.
- **Tax tracking:** tax is due 30 days after a sale and can be paid in parts. `/tax` lists what's owed, `/tax/monthly` gives a monthly document you can print or save as PDF, `/tax/monthly.csv` exports it, and `/reports/taxes` shows a monthly chart.
- **Storage:** a local JSON file by default, or MongoDB.

## Tech stack

- Python 3, Flask, Jinja templates
- Local JSON storage or MongoDB (`pymongo`)
- pywebview and PyInstaller for the desktop app
- Vercel (`api/index.py`) for hosting

## Getting started

```bash
git clone https://github.com/geemalfernando/system.git
cd system
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
python server.py
```

Open http://127.0.0.1:5000.

### Configuration

All settings live in `.env` (see [`.env.example`](.env.example)):

| Name | Default | Purpose |
| --- | --- | --- |
| `STORAGE_BACKEND` | `local` | `local` for a JSON file, `mongo` for MongoDB |
| `APP_DATA_DIR` | `~/.lion_car_sale` | Where `data.json` and uploads live |
| `DATABASE_URL` | empty | MongoDB connection string, only for `mongo` |
| `UPLOAD_FOLDER` | `~/.lion_car_sale/uploads` | Where receipt and document scans are saved |
| `MAX_CONTENT_LENGTH_MB` | `25` | Upload size limit |

### Desktop app (macOS)

```bash
python -m pip install -r requirements-desktop.txt
python desktop.py
```

To build a `.app`:

```bash
pyinstaller --windowed --name LionCarSale desktop.py --add-data "templates:templates" --add-data "static:static"
open dist/LionCarSale.app
```

### Command-line version

`app.py` is the original CLI. It saves to `sales.json` and supports new sale, edit sale, list sales and view receipt.

```bash
python3 app.py
```

## Tests

```bash
python -m pip install pytest
python -m pytest
```

The smoke tests render every main page with local storage in a temporary folder.

## Project structure

```text
.
├── server.py          Flask web app (routes, tax logic)
├── storage_local.py   JSON file storage
├── templates/         Jinja pages
├── static/            CSS and JS
├── desktop.py         Desktop wrapper
├── app.py             Original CLI
├── api/index.py       Vercel entry
└── tests/             Smoke tests
```
