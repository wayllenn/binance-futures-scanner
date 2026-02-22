# Binance Futures Scanner

Backend service that scans Binance USDT Perpetual Futures contracts and generates risk alerts based on:

- Open Interest change
- Funding rate extremes
- Price variation
- Volume filter

## Endpoints

### Health check
GET /

Returns:
{
  ok: true,
  service: "binance-futures-scanner",
  ts: <timestamp>
}

### Scanner
GET /scan

Returns:
{
  ts,
  analyzed,
  flaggedCount,
  flagged,
  config
}

## Local Run

Install dependencies:

npm install

Start server:

npm start

Server runs on:
http://localhost:3000

## Deployment Note

This service must be deployed in a region allowed by Binance Futures API.
Some US-based regions may return HTTP 451 (restricted location).
