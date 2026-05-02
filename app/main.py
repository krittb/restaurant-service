import csv
import json
import logging
import os
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import Boolean, Column, DateTime, Float, ForeignKey, Integer, String, create_engine, event, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, declarative_base, relationship, sessionmaker


SERVICE_NAME = "restaurant-service"
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./data/restaurant.db")
SEED_DIR = Path(__file__).resolve().parents[1] / "seed"

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger(SERVICE_NAME)

if DATABASE_URL.startswith("sqlite:///"):
    db_path = DATABASE_URL.replace("sqlite:///", "", 1)
    db_dir = os.path.dirname(db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {},
)


@event.listens_for(engine, "connect")
def enable_sqlite_foreign_keys(dbapi_connection, connection_record):
    if DATABASE_URL.startswith("sqlite"):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()


SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

REQUEST_COUNT = Counter("http_requests_total", "Total HTTP requests", ["service", "method", "path", "status"])
REQUEST_LATENCY = Histogram("http_request_duration_seconds", "HTTP request duration in seconds", ["service", "method", "path"])


class Restaurant(Base):
    __tablename__ = "restaurants"

    restaurant_id = Column(Integer, primary_key=True, index=True)
    name = Column(String(150), nullable=False, index=True)
    cuisine = Column(String(80), nullable=False, index=True)
    city = Column(String(80), nullable=False, index=True)
    rating = Column(Float, nullable=False, default=0)
    is_open = Column(Boolean, nullable=False, default=True, index=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)

    menu_items = relationship("MenuItem", back_populates="restaurant", cascade="all, delete-orphan")


class MenuItem(Base):
    __tablename__ = "menu_items"

    item_id = Column(Integer, primary_key=True, index=True)
    restaurant_id = Column(Integer, ForeignKey("restaurants.restaurant_id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(150), nullable=False, index=True)
    category = Column(String(80), nullable=False, index=True)
    price = Column(Float, nullable=False)
    is_available = Column(Boolean, nullable=False, default=True, index=True)

    restaurant = relationship("Restaurant", back_populates="menu_items")


class RestaurantCreate(BaseModel):
    name: str = Field(..., min_length=2, max_length=150)
    cuisine: str = Field(..., min_length=2, max_length=80)
    city: str = Field(..., min_length=2, max_length=80)
    rating: float = Field(0, ge=0, le=5)
    is_open: bool = True


class RestaurantUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=2, max_length=150)
    cuisine: Optional[str] = Field(None, min_length=2, max_length=80)
    city: Optional[str] = Field(None, min_length=2, max_length=80)
    rating: Optional[float] = Field(None, ge=0, le=5)
    is_open: Optional[bool] = None


class MenuItemCreate(BaseModel):
    restaurant_id: int
    name: str = Field(..., min_length=2, max_length=150)
    category: str = Field(..., min_length=2, max_length=80)
    price: float = Field(..., gt=0)
    is_available: bool = True


class MenuItemUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=2, max_length=150)
    category: Optional[str] = Field(None, min_length=2, max_length=80)
    price: Optional[float] = Field(None, gt=0)
    is_available: Optional[bool] = None


class MenuItemOut(MenuItemCreate):
    model_config = ConfigDict(from_attributes=True)

    item_id: int


class RestaurantOut(RestaurantCreate):
    model_config = ConfigDict(from_attributes=True)

    restaurant_id: int
    created_at: datetime


class RestaurantDetail(RestaurantOut):
    menu_items: list[MenuItemOut] = []


class RestaurantPage(BaseModel):
    page: int
    size: int
    total: int
    items: list[RestaurantOut]


class MenuItemPage(BaseModel):
    page: int
    size: int
    total: int
    items: list[MenuItemOut]


class QuoteLineIn(BaseModel):
    item_id: int
    quantity: int = Field(..., ge=1, le=5)


class QuoteRequest(BaseModel):
    items: list[QuoteLineIn] = Field(..., min_length=1, max_length=20)


class QuoteLineOut(BaseModel):
    item_id: int
    name: str
    category: str
    price: float
    quantity: int
    subtotal: float


class QuoteResponse(BaseModel):
    restaurant_id: int
    restaurant_name: str
    restaurant_city: str
    is_open: bool
    subtotal: float
    items: list[QuoteLineOut]


class ErrorResponse(BaseModel):
    code: str
    message: str
    correlationId: str


app = FastAPI(
    title="Online Food Delivery - Restaurant & Menu Service",
    version="1.0.0",
    description="Owns restaurant catalog, menu availability, and pricing.",
)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def parse_dt(value: str) -> datetime:
    return datetime.fromisoformat(value.strip()) if value else datetime.utcnow()


def parse_bool(value: str) -> bool:
    return value.strip().lower() in {"true", "1", "yes", "y"}


def error_payload(request: Request, code: str, message: str) -> dict:
    return {
        "code": code,
        "message": message,
        "correlationId": getattr(request.state, "correlation_id", "unknown"),
    }


def fail(status_code: int, code: str, message: str):
    raise HTTPException(status_code=status_code, detail={"code": code, "message": message})


def route_path(request: Request) -> str:
    route = request.scope.get("route")
    return getattr(route, "path", request.url.path)


@app.middleware("http")
async def correlation_logging_metrics(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-Id") or str(uuid.uuid4())
    request.state.correlation_id = correlation_id
    started = time.perf_counter()
    status_code = 500
    path = route_path(request)
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["X-Correlation-Id"] = correlation_id
        return response
    finally:
        latency_ms = round((time.perf_counter() - started) * 1000, 2)
        REQUEST_COUNT.labels(SERVICE_NAME, request.method, path, str(status_code)).inc()
        REQUEST_LATENCY.labels(SERVICE_NAME, request.method, path).observe(latency_ms / 1000)
        logger.info(
            json.dumps(
                {
                    "service": SERVICE_NAME,
                    "correlationId": correlation_id,
                    "method": request.method,
                    "path": path,
                    "status": status_code,
                    "latencyMs": latency_ms,
                }
            )
        )


@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    detail = exc.detail if isinstance(exc.detail, dict) else {"code": "HTTP_ERROR", "message": str(exc.detail)}
    return JSONResponse(
        status_code=exc.status_code,
        content=error_payload(request, detail.get("code", "HTTP_ERROR"), detail.get("message", "Request failed")),
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=422, content=error_payload(request, "VALIDATION_ERROR", "Request validation failed"))


def seed_data():
    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    try:
        if db.query(Restaurant).count() == 0:
            with open(SEED_DIR / "restaurants.csv", newline="", encoding="utf-8") as handle:
                for row in csv.DictReader(handle):
                    db.add(
                        Restaurant(
                            restaurant_id=int(row["restaurant_id"]),
                            name=row["name"],
                            cuisine=row["cuisine"],
                            city=row["city"],
                            rating=float(row["rating"]),
                            is_open=parse_bool(row["is_open"]),
                            created_at=parse_dt(row["created_at"]),
                        )
                    )
            db.commit()
        if db.query(MenuItem).count() == 0:
            with open(SEED_DIR / "menu_items.csv", newline="", encoding="utf-8") as handle:
                for row in csv.DictReader(handle):
                    db.add(
                        MenuItem(
                            item_id=int(row["item_id"]),
                            restaurant_id=int(row["restaurant_id"]),
                            name=row["name"],
                            category=row["category"],
                            price=float(row["price"]),
                            is_available=parse_bool(row["is_available"]),
                        )
                    )
            db.commit()
    finally:
        db.close()


@app.on_event("startup")
def on_startup():
    seed_data()


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/restaurants", response_model=RestaurantPage)
def list_restaurants(
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=100),
    city: Optional[str] = None,
    cuisine: Optional[str] = None,
    is_open: Optional[bool] = None,
    db: Session = Depends(get_db),
):
    query = db.query(Restaurant)
    if city:
        query = query.filter(Restaurant.city.ilike(f"%{city}%"))
    if cuisine:
        query = query.filter(Restaurant.cuisine.ilike(f"%{cuisine}%"))
    if is_open is not None:
        query = query.filter(Restaurant.is_open == is_open)
    total = query.count()
    items = query.order_by(Restaurant.restaurant_id).offset((page - 1) * size).limit(size).all()
    return {"page": page, "size": size, "total": total, "items": items}


@app.post("/v1/restaurants", response_model=RestaurantOut, status_code=201)
def create_restaurant(payload: RestaurantCreate, db: Session = Depends(get_db)):
    restaurant = Restaurant(**payload.model_dump(), created_at=datetime.utcnow())
    db.add(restaurant)
    db.commit()
    db.refresh(restaurant)
    return restaurant


@app.get("/v1/restaurants/{restaurant_id}", response_model=RestaurantDetail)
def get_restaurant(restaurant_id: int, db: Session = Depends(get_db)):
    restaurant = db.get(Restaurant, restaurant_id)
    if not restaurant:
        fail(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    return restaurant


@app.put("/v1/restaurants/{restaurant_id}", response_model=RestaurantOut)
def update_restaurant(restaurant_id: int, payload: RestaurantUpdate, db: Session = Depends(get_db)):
    restaurant = db.get(Restaurant, restaurant_id)
    if not restaurant:
        fail(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(restaurant, field, value)
    db.commit()
    db.refresh(restaurant)
    return restaurant


@app.delete("/v1/restaurants/{restaurant_id}", status_code=204)
def delete_restaurant(restaurant_id: int, db: Session = Depends(get_db)):
    restaurant = db.get(Restaurant, restaurant_id)
    if not restaurant:
        fail(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    db.delete(restaurant)
    db.commit()
    return Response(status_code=204)


@app.get("/v1/restaurants/{restaurant_id}/menu-items", response_model=list[MenuItemOut])
def menu_for_restaurant(
    restaurant_id: int,
    category: Optional[str] = None,
    is_available: Optional[bool] = None,
    db: Session = Depends(get_db),
):
    if not db.get(Restaurant, restaurant_id):
        fail(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    query = db.query(MenuItem).filter(MenuItem.restaurant_id == restaurant_id)
    if category:
        query = query.filter(MenuItem.category.ilike(f"%{category}%"))
    if is_available is not None:
        query = query.filter(MenuItem.is_available == is_available)
    return query.order_by(MenuItem.item_id).all()


@app.get("/v1/menu-items", response_model=MenuItemPage)
def list_menu_items(
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=100),
    restaurant_id: Optional[int] = None,
    category: Optional[str] = None,
    is_available: Optional[bool] = None,
    db: Session = Depends(get_db),
):
    query = db.query(MenuItem)
    if restaurant_id:
        query = query.filter(MenuItem.restaurant_id == restaurant_id)
    if category:
        query = query.filter(MenuItem.category.ilike(f"%{category}%"))
    if is_available is not None:
        query = query.filter(MenuItem.is_available == is_available)
    total = query.count()
    items = query.order_by(MenuItem.item_id).offset((page - 1) * size).limit(size).all()
    return {"page": page, "size": size, "total": total, "items": items}


@app.post("/v1/menu-items", response_model=MenuItemOut, status_code=201)
def create_menu_item(payload: MenuItemCreate, db: Session = Depends(get_db)):
    if not db.get(Restaurant, payload.restaurant_id):
        fail(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    item = MenuItem(**payload.model_dump())
    db.add(item)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        fail(400, "MENU_ITEM_INVALID", "Menu item could not be created")
    db.refresh(item)
    return item


@app.get("/v1/menu-items/{item_id}", response_model=MenuItemOut)
def get_menu_item(item_id: int, db: Session = Depends(get_db)):
    item = db.get(MenuItem, item_id)
    if not item:
        fail(404, "MENU_ITEM_NOT_FOUND", "Menu item not found")
    return item


@app.put("/v1/menu-items/{item_id}", response_model=MenuItemOut)
def update_menu_item(item_id: int, payload: MenuItemUpdate, db: Session = Depends(get_db)):
    item = db.get(MenuItem, item_id)
    if not item:
        fail(404, "MENU_ITEM_NOT_FOUND", "Menu item not found")
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(item, field, value)
    db.commit()
    db.refresh(item)
    return item


@app.delete("/v1/menu-items/{item_id}", status_code=204)
def delete_menu_item(item_id: int, db: Session = Depends(get_db)):
    item = db.get(MenuItem, item_id)
    if not item:
        fail(404, "MENU_ITEM_NOT_FOUND", "Menu item not found")
    db.delete(item)
    db.commit()
    return Response(status_code=204)


@app.post("/v1/restaurants/{restaurant_id}/quote", response_model=QuoteResponse, responses={400: {"model": ErrorResponse}})
def quote_order(restaurant_id: int, payload: QuoteRequest, db: Session = Depends(get_db)):
    restaurant = db.get(Restaurant, restaurant_id)
    if not restaurant:
        fail(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    if not restaurant.is_open:
        fail(409, "RESTAURANT_CLOSED", "Restaurant is currently closed")

    requested_ids = [line.item_id for line in payload.items]
    if len(requested_ids) != len(set(requested_ids)):
        fail(400, "DUPLICATE_ITEMS", "Each menu item can be submitted only once")

    items = db.query(MenuItem).filter(MenuItem.item_id.in_(requested_ids)).all()
    by_id = {item.item_id: item for item in items}
    quote_lines = []
    subtotal = 0.0

    for line in payload.items:
        item = by_id.get(line.item_id)
        if not item or item.restaurant_id != restaurant_id:
            fail(404, "MENU_ITEM_NOT_FOUND", f"Menu item {line.item_id} is not available for this restaurant")
        if not item.is_available:
            fail(409, "MENU_ITEM_UNAVAILABLE", f"Menu item {line.item_id} is unavailable")
        line_subtotal = round(item.price * line.quantity, 2)
        subtotal += line_subtotal
        quote_lines.append(
            {
                "item_id": item.item_id,
                "name": item.name,
                "category": item.category,
                "price": round(item.price, 2),
                "quantity": line.quantity,
                "subtotal": line_subtotal,
            }
        )

    return {
        "restaurant_id": restaurant.restaurant_id,
        "restaurant_name": restaurant.name,
        "restaurant_city": restaurant.city,
        "is_open": restaurant.is_open,
        "subtotal": round(subtotal, 2),
        "items": quote_lines,
    }
