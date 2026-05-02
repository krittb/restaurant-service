# Restaurant & Menu Service

Owns `restaurants` and `menu_items`. Order Service calls `POST /v1/restaurants/{restaurant_id}/quote` to validate restaurant status, item availability, and authoritative prices.

## Run locally

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8002
```

## Main endpoints

- `GET /v1/restaurants`
- `GET /v1/restaurants/{restaurant_id}`
- `GET /v1/restaurants/{restaurant_id}/menu-items`
- `POST /v1/restaurants/{restaurant_id}/quote`
- `GET /v1/menu-items`
- `PUT /v1/menu-items/{item_id}`
