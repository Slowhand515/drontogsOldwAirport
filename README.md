# DroneTogs v3.2 High Volume Stable ZIP/Airport Search

Deploy on Render with:

- Environment: Node
- Build Command: `npm install`
- Start Command: `npm start`

## Features

- One search field accepts either a 5-digit ZIP code or 4-character airport identifier such as `KJFK`.
- ZIP search returns the 5 closest METAR/TAF airport results.
- Airport ID search returns that airport plus the 4 closest airport results.
- Auto-location remains enabled.
- Paste & Decode is removed from the visible app workflow.
- The entire Load Example block has been removed.
- High-volume hardening remains enabled: bounded cache, rate limiting, cache headers, `/ready` endpoint, and startup cache warming.

## Test after deploy

- `/health`
- `/ready`
- `/api/test-weather`
- `/api/airport-nearby/KJFK`
- `/api/nearby?lat=40.6413&lon=-73.7781`

Expected version: `3.2.0-high-volume-stable-no-examples`
