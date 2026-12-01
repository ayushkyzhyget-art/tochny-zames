import csv
import io
import logging
import math
import threading
from datetime import datetime
from pathlib import Path
from statistics import NormalDist
from typing import Any, Optional

import numpy as np
import pandas as pd
import requests
from fastapi import FastAPI, File, HTTPException, Query, Request, UploadFile
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, Response
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
MAX_CSV_SIZE = 10 * 1024 * 1024
QUALITY_THRESHOLD = 95.0
WEEKDAYS = ["понедельник", "вторник", "среда", "четверг", "пятница", "суббота", "воскресенье"]
MONTHS = ["января", "февраля", "марта", "апреля", "мая", "июня", "июля", "августа", "сентября", "октября", "ноября", "декабря"]

STORES = [
    {"store_id": "lenina", "store_name": "Пекарня на Ленина, 42", "factor": 1.0, "saturday": 1.16, "sunday": 1.06},
    {"store_id": "university", "store_name": "Кофейня у Университета", "factor": 0.82, "saturday": 0.68, "sunday": 0.60},
    {"store_id": "quarter", "store_name": "Точка в БЦ Квартал", "factor": 0.76, "saturday": 0.40, "sunday": 0.34},
]

SKUS = [
    {"sku_id": "borodinsky", "sku_name": "Бородинский хлеб", "category": "Хлеб", "base": 48, "price": 110, "cost": 48, "markdown_price": 25, "bias": 0.98, "defect_rate": 0.010},
    {"sku_id": "baton", "sku_name": "Батон нарезной", "category": "Хлеб", "base": 42, "price": 95, "cost": 38, "markdown_price": 20, "bias": 1.03, "defect_rate": 0.009},
    {"sku_id": "darnitsky", "sku_name": "Хлеб дарницкий", "category": "Хлеб", "base": 36, "price": 105, "cost": 45, "markdown_price": 22, "bias": 0.96, "defect_rate": 0.011},
    {"sku_id": "wholegrain", "sku_name": "Хлеб цельнозерновой", "category": "Хлеб", "base": 30, "price": 145, "cost": 65, "markdown_price": 30, "bias": 1.02, "defect_rate": 0.012},
    {"sku_id": "baguette", "sku_name": "Багет французский", "category": "Хлеб", "base": 34, "price": 120, "cost": 46, "markdown_price": 20, "bias": 1.05, "defect_rate": 0.010},
    {"sku_id": "croissant", "sku_name": "Круассан сливочный", "category": "Выпечка", "base": 40, "price": 180, "cost": 72, "markdown_price": 35, "bias": 0.91, "defect_rate": 0.014},
    {"sku_id": "almond_croissant", "sku_name": "Круассан с миндалём", "category": "Выпечка", "base": 25, "price": 230, "cost": 98, "markdown_price": 45, "bias": 0.94, "defect_rate": 0.015},
    {"sku_id": "cinnabon", "sku_name": "Синнабон с корицей", "category": "Выпечка", "base": 29, "price": 210, "cost": 84, "markdown_price": 40, "bias": 1.08, "defect_rate": 0.016},
    {"sku_id": "poppy_bun", "sku_name": "Булочка с маком", "category": "Выпечка", "base": 32, "price": 110, "cost": 42, "markdown_price": 18, "bias": 1.10, "defect_rate": 0.012},
    {"sku_id": "vatrushka", "sku_name": "Ватрушка с творогом", "category": "Выпечка", "base": 31, "price": 135, "cost": 52, "markdown_price": 25, "bias": 0.99, "defect_rate": 0.014},
    {"sku_id": "cabbage_pie", "sku_name": "Пирожок с капустой", "category": "Пироги", "base": 27, "price": 95, "cost": 36, "markdown_price": 15, "bias": 1.09, "defect_rate": 0.012},
    {"sku_id": "meat_pie", "sku_name": "Пирожок с мясом", "category": "Пироги", "base": 30, "price": 145, "cost": 58, "markdown_price": 25, "bias": 0.97, "defect_rate": 0.013},
    {"sku_id": "ciabatta", "sku_name": "Чиабатта", "category": "Хлеб", "base": 25, "price": 150, "cost": 62, "markdown_price": 28, "bias": 1.01, "defect_rate": 0.011},
    {"sku_id": "focaccia", "sku_name": "Фокачча с розмарином", "category": "Хлеб", "base": 19, "price": 190, "cost": 82, "markdown_price": 35, "bias": 1.15, "defect_rate": 0.015},
    {"sku_id": "berry_tart", "sku_name": "Тарталетка с ягодами", "category": "Десерты", "base": 21, "price": 240, "cost": 105, "markdown_price": 45, "bias": 1.12, "defect_rate": 0.021},
    {"sku_id": "eclair", "sku_name": "Эклер ванильный", "category": "Десерты", "base": 27, "price": 195, "cost": 82, "markdown_price": 35, "bias": 0.98, "defect_rate": 0.019},
]

REQUIRED_COLUMNS = [
    "date", "store_id", "store_name", "sku_id", "sku_name", "category",
    "price", "cost", "markdown_price", "sales_qty", "produced_qty",
    "overproduction_qty", "defect_qty", "stockout_flag",
]
OPTIONAL_COLUMNS = ["demand_qty", "lost_sales_qty"]
NUMERIC_COLUMNS = [
    "price", "cost", "markdown_price", "sales_qty", "produced_qty",
    "overproduction_qty", "defect_qty", "stockout_flag", "demand_qty", "lost_sales_qty",
]
QUANTITY_COLUMNS = ["sales_qty", "produced_qty", "overproduction_qty", "defect_qty", "demand_qty", "lost_sales_qty"]
AUDIT_COLUMNS = [
    "store_name", "sku_name", "category", "price", "cost", "markdown_price",
    "sales_qty", "produced_qty", "overproduction_qty", "defect_qty", "stockout_flag",
]
COLUMN_LABELS = {
    "date": "Дата",
    "store_id": "Код точки",
    "store_name": "Точка",
    "sku_id": "Код позиции",
    "sku_name": "Позиция",
    "category": "Категория",
    "price": "Цена, ₽",
    "cost": "Себестоимость, ₽",
    "markdown_price": "Цена уценки, ₽",
    "sales_qty": "Продажи, шт.",
    "produced_qty": "Выпуск, шт.",
    "overproduction_qty": "Перепроизводство, шт.",
    "defect_qty": "Брак, шт.",
    "stockout_flag": "Признак дефицита",
    "demand_qty": "Оценка спроса, шт.",
    "lost_sales_qty": "Недопродажи, шт.",
}

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("tochny_zames")
app = FastAPI(title="Точный замес", docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(GZipMiddleware, minimum_size=1000)
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))


class CopilotRequest(BaseModel):
    question: str = Field(min_length=1, max_length=4000)
    api_key: Optional[str] = Field(default=None, max_length=500)
    base_url: Optional[str] = Field(default=None, max_length=1000)
    model: Optional[str] = Field(default=None, max_length=200)
    store_id: str = "all"


class DatasetRepository:
    def __init__(self) -> None:
        self._frame: Optional[pd.DataFrame] = None
        self._source = "Демонстрационный набор данных"
        self._updated_at = datetime.now()
        self._lock = threading.RLock()

    def snapshot(self) -> tuple[pd.DataFrame, str, datetime]:
        with self._lock:
            if self._frame is None:
                self._frame = generate_dataset()
                self._updated_at = datetime.now()
            return self._frame.copy(), self._source, self._updated_at

    def replace(self, frame: pd.DataFrame, source: str) -> None:
        with self._lock:
            self._frame = frame.copy()
            self._source = source
            self._updated_at = datetime.now()


repository = DatasetRepository()


def money(value: float) -> str:
    return f"{int(round(float(value))):,} ₽".replace(",", " ")


def number(value: float, digits: int = 1) -> str:
    return f"{float(value):,.{digits}f}".replace(",", " ").replace(".", ",")


def percent_change(current: float, previous: float) -> Optional[float]:
    if abs(previous) < 1e-9:
        return 0.0 if abs(current) < 1e-9 else None
    return round((current - previous) / abs(previous) * 100, 1)


def date_label(value: pd.Timestamp, with_weekday: bool = False) -> str:
    value = pd.Timestamp(value)
    prefix = f"{WEEKDAYS[value.weekday()]}, " if with_weekday else ""
    return f"{prefix}{value.day} {MONTHS[value.month - 1]}"


def parse_date_values(values: pd.Series) -> pd.Series:
    if pd.api.types.is_datetime64_any_dtype(values):
        return pd.to_datetime(values, errors="coerce")
    text = values.astype("string").str.strip()
    result = pd.Series(pd.NaT, index=values.index, dtype="datetime64[ns]")
    iso_mask = text.str.match(r"^\d{4}-\d{1,2}-\d{1,2}(?:$|[ T])", na=False)
    if iso_mask.any():
        result.loc[iso_mask] = pd.to_datetime(text.loc[iso_mask], errors="coerce", yearfirst=True, format="mixed")
    other_mask = text.notna() & text.ne("") & ~iso_mask
    if other_mask.any():
        result.loc[other_mask] = pd.to_datetime(text.loc[other_mask], errors="coerce", dayfirst=True, format="mixed")
    return result


def generate_dataset() -> pd.DataFrame:
    rng = np.random.default_rng(20261201)
    dates = pd.date_range(end=pd.Timestamp.today().normalize() - pd.Timedelta(days=1), periods=90, freq="D")
    rows: list[dict[str, Any]] = []
    weekday_factors = [0.94, 0.96, 0.99, 1.03, 1.19]
    for store in STORES:
        for sku in SKUS:
            for day_index, current_date in enumerate(dates):
                weekday = current_date.weekday()
                seasonality = weekday_factors[weekday] if weekday < 5 else store["saturday"] if weekday == 5 else store["sunday"]
                growth = 1 + 0.0012 * day_index
                payday = 1.06 if current_date.day in (5, 20) else 1.0
                expected = sku["base"] * store["factor"] * seasonality * growth * payday
                demand = max(0, int(round(expected * float(rng.normal(1.0, 0.16)) + float(rng.normal(0, 1.8)))))
                production_noise = float(rng.normal(1.0, 0.13))
                friday_adjustment = 1.04 if weekday == 4 else 1.0
                produced = max(0, int(round(expected * sku["bias"] * production_noise * friday_adjustment)))
                defect = min(produced, int(rng.poisson(max(0.12, produced * sku["defect_rate"]))))
                available = max(0, produced - defect)
                sales = min(demand, available)
                overproduction = max(0, available - sales)
                lost_sales = max(0, demand - sales)
                rows.append({
                    "date": current_date,
                    "store_id": store["store_id"],
                    "store_name": store["store_name"],
                    "sku_id": sku["sku_id"],
                    "sku_name": sku["sku_name"],
                    "category": sku["category"],
                    "price": float(sku["price"]),
                    "cost": float(sku["cost"]),
                    "markdown_price": float(sku["markdown_price"]),
                    "sales_qty": sales,
                    "produced_qty": produced,
                    "overproduction_qty": overproduction,
                    "defect_qty": defect,
                    "stockout_flag": int(lost_sales > 0),
                    "demand_qty": demand,
                    "lost_sales_qty": lost_sales,
                })
    frame = pd.DataFrame(rows)
    missing_cells = int(round(len(frame) * len(AUDIT_COLUMNS) * 0.016))
    positions = rng.choice(len(frame) * len(AUDIT_COLUMNS), size=missing_cells, replace=False)
    for position in positions:
        row_index = int(position // len(AUDIT_COLUMNS))
        column = AUDIT_COLUMNS[int(position % len(AUDIT_COLUMNS))]
        frame.iat[row_index, frame.columns.get_loc(column)] = np.nan
    return frame.sort_values(["date", "store_id", "sku_id"]).reset_index(drop=True)


def normalize_frame(source: pd.DataFrame) -> pd.DataFrame:
    frame = source.copy()
    for column in REQUIRED_COLUMNS + OPTIONAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = np.nan
    frame["date"] = parse_date_values(frame["date"])
    frame = frame.dropna(subset=["date", "store_id", "sku_id"]).copy()
    frame["store_id"] = frame["store_id"].astype(str).str.strip()
    frame["sku_id"] = frame["sku_id"].astype(str).str.strip()
    store_names = {item["store_id"]: item["store_name"] for item in STORES}
    sku_names = {item["sku_id"]: item["sku_name"] for item in SKUS}
    categories = {item["sku_id"]: item["category"] for item in SKUS}
    for column, fallback in (("store_name", "store_id"), ("sku_name", "sku_id")):
        frame[column] = frame[column].where(frame[column].notna() & (frame[column].astype(str).str.strip() != ""), np.nan)
        known = store_names if column == "store_name" else sku_names
        key = "store_id" if column == "store_name" else "sku_id"
        discovered = frame.dropna(subset=[column]).drop_duplicates(key).set_index(key)[column].to_dict()
        frame[column] = frame[column].fillna(frame[key].map(known)).fillna(frame[key].map(discovered)).fillna(frame[fallback])
    frame["category"] = frame["category"].where(frame["category"].notna() & (frame["category"].astype(str).str.strip() != ""), np.nan)
    frame["category"] = frame["category"].fillna(frame["sku_id"].map(categories)).fillna("Без категории")
    for column in NUMERIC_COLUMNS:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    for column, default in (("price", 0.0), ("cost", 0.0), ("markdown_price", 0.0), ("sales_qty", 0.0), ("produced_qty", 0.0), ("defect_qty", 0.0)):
        group_median = frame.groupby(["store_id", "sku_id"])[column].transform("median")
        frame[column] = frame[column].fillna(group_median).fillna(frame[column].median()).fillna(default).clip(lower=0)
    calculated_overproduction = (frame["produced_qty"] - frame["defect_qty"] - frame["sales_qty"]).clip(lower=0)
    frame["overproduction_qty"] = frame["overproduction_qty"].fillna(calculated_overproduction).clip(lower=0)
    raw_lost = frame["lost_sales_qty"].copy()
    raw_demand = frame["demand_qty"].copy()
    estimated_lost = raw_lost.fillna((raw_demand - frame["sales_qty"]).clip(lower=0))
    frame["stockout_flag"] = frame["stockout_flag"].fillna((estimated_lost.fillna(0) > 0).astype(float)).clip(0, 1).round()
    estimated_demand = raw_demand.fillna(frame["sales_qty"] + estimated_lost.fillna(0))
    still_missing = estimated_demand.isna()
    estimated_demand.loc[still_missing] = frame.loc[still_missing, "sales_qty"] * np.where(frame.loc[still_missing, "stockout_flag"] == 1, 1.12, 1.0)
    frame["demand_qty"] = estimated_demand.clip(lower=0)
    frame["lost_sales_qty"] = raw_lost.fillna((frame["demand_qty"] - frame["sales_qty"]).clip(lower=0)).fillna(0).clip(lower=0)
    frame["demand_qty"] = np.maximum(frame["demand_qty"], frame["sales_qty"] + frame["lost_sales_qty"])
    for column in QUANTITY_COLUMNS:
        frame[column] = frame[column].round().clip(lower=0)
    frame["revenue"] = frame["sales_qty"] * frame["price"]
    frame["overproduction_value"] = frame["overproduction_qty"] * frame["cost"]
    frame["defect_value"] = frame["defect_qty"] * frame["cost"]
    frame["lost_margin"] = frame["lost_sales_qty"] * (frame["price"] - frame["cost"]).clip(lower=0)
    return frame.sort_values(["date", "store_id", "sku_id"]).reset_index(drop=True)


def selected_frame(frame: pd.DataFrame, store_id: str) -> pd.DataFrame:
    if store_id == "all":
        return frame.copy()
    result = frame.loc[frame["store_id"] == store_id].copy()
    if result.empty:
        raise HTTPException(status_code=404, detail="Выбранная точка не найдена в активном наборе данных.")
    return result


def demand_baseline(history: pd.DataFrame, target: pd.Timestamp) -> tuple[float, float, float, pd.DataFrame, pd.DataFrame]:
    valid = history.loc[(history["stockout_flag"] == 0) & history["sales_qty"].notna()].sort_values("date")
    if valid.empty:
        return 0.0, 1.0, 0.0, valid, valid
    same_weekday = valid.loc[valid["date"].dt.weekday == target.weekday()].tail(12)
    base_sample = same_weekday if len(same_weekday) >= 2 else valid.tail(28)
    weekday_median = float(base_sample["sales_qty"].median())
    last_fourteen = valid.tail(14)
    previous_fourteen = valid.iloc[-28:-14]
    if len(previous_fourteen) >= 5 and float(previous_fourteen["sales_qty"].mean()) > 0:
        momentum = float(last_fourteen["sales_qty"].mean()) / float(previous_fourteen["sales_qty"].mean())
        momentum = float(np.clip(momentum, 0.80, 1.20))
    else:
        momentum = 1.0
    baseline = max(0.0, weekday_median * momentum)
    return baseline, weekday_median, momentum, valid, base_sample


def add_baselines(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    result["baseline"] = np.nan
    for _, group in result.groupby(["store_id", "sku_id"], sort=False):
        group = group.sort_values("date")
        indices = group.index.to_numpy()
        weekdays = group["date"].dt.weekday.to_numpy()
        sales = group["sales_qty"].to_numpy(dtype=float)
        stockouts = group["stockout_flag"].to_numpy(dtype=float)
        for position in range(21, len(group)):
            valid_indices = np.flatnonzero(stockouts[:position] == 0)
            if len(valid_indices) < 14:
                continue
            same_weekday = valid_indices[weekdays[valid_indices] == weekdays[position]][-12:]
            sample = same_weekday if len(same_weekday) >= 2 else valid_indices[-28:]
            if len(sample) < 2:
                continue
            last_fourteen = valid_indices[-14:]
            previous_fourteen = valid_indices[-28:-14]
            momentum = 1.0
            if len(previous_fourteen) >= 5 and float(np.mean(sales[previous_fourteen])) > 0:
                momentum = float(np.clip(np.mean(sales[last_fourteen]) / np.mean(sales[previous_fourteen]), 0.80, 1.20))
            result.at[indices[position], "baseline"] = max(0.0, float(np.median(sales[sample])) * momentum)
    return result


def summarize(frame: pd.DataFrame) -> dict[str, float]:
    sales = float(frame["sales_qty"].sum())
    produced = float(frame["produced_qty"].sum())
    overproduction = float(frame["overproduction_qty"].sum())
    demand = float(frame["demand_qty"].sum())
    lost = float(frame["lost_sales_qty"].sum())
    evaluated = frame.loc[frame["baseline"].notna() & (frame["stockout_flag"] == 0)].copy()
    actual = float(evaluated["sales_qty"].sum())
    if actual > 0:
        wape = float((evaluated["sales_qty"] - evaluated["baseline"]).abs().sum() / actual * 100)
        bias = float(((evaluated["baseline"] - evaluated["sales_qty"]).sum()) / actual * 100)
    else:
        wape = 0.0
        bias = 0.0
    return {
        "revenue": float(frame["revenue"].sum()),
        "sales_qty": sales,
        "produced_qty": produced,
        "overproduction_qty": overproduction,
        "overproduction_value": float(frame["overproduction_value"].sum()),
        "overproduction_pct": overproduction / produced * 100 if produced else 0.0,
        "defect_qty": float(frame["defect_qty"].sum()),
        "defect_value": float(frame["defect_value"].sum()),
        "lost_qty": lost,
        "lost_margin": float(frame["lost_margin"].sum()),
        "availability": max(0.0, 100 - lost / demand * 100) if demand else 100.0,
        "wape": wape,
        "bias": bias,
        "evaluated_rows": float(len(evaluated)),
    }


def scalar(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, pd.Timestamp):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, (np.integer, int)):
        return int(value)
    if isinstance(value, (np.floating, float)):
        return None if not math.isfinite(float(value)) else round(float(value), 2)
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return str(value)


def build_audit(raw: pd.DataFrame, clean: pd.DataFrame) -> dict[str, Any]:
    total_cells = max(1, len(raw) * len(AUDIT_COLUMNS))
    present_cells = 0
    columns = []
    for column in AUDIT_COLUMNS:
        values = raw[column] if column in raw.columns else pd.Series(np.nan, index=raw.index)
        present = values.notna() & (values.astype(str).str.strip() != "")
        present_count = int(present.sum())
        present_cells += present_count
        missing = int(len(raw) - present_count)
        columns.append({
            "key": column,
            "label": COLUMN_LABELS[column],
            "percent": round(present_count / len(raw) * 100, 1) if len(raw) else 0.0,
            "missing": missing,
            "total": int(len(raw)),
        })
    quality = round(present_cells / total_cells * 100, 1) if len(raw) else 0.0
    preview_frame = raw.sort_values("date", ascending=False).head(15)
    preview = []
    for _, row in preview_frame.iterrows():
        preview.append({column: scalar(row.get(column)) for column in REQUIRED_COLUMNS + OPTIONAL_COLUMNS})
    stockout_rows = int((clean["stockout_flag"] == 1).sum())
    return {
        "quality": quality,
        "threshold": QUALITY_THRESHOLD,
        "is_healthy": quality >= QUALITY_THRESHOLD,
        "status": "Данные пригодны для прогноза" if quality >= QUALITY_THRESHOLD else "Требуется восполнить данные",
        "rows": int(len(raw)),
        "columns": columns,
        "preview": preview,
        "stockout": {
            "normal_rows": int(len(clean) - stockout_rows),
            "stockout_rows": stockout_rows,
            "stockout_share": round(stockout_rows / len(clean) * 100, 1) if len(clean) else 0.0,
            "lost_qty": int(clean["lost_sales_qty"].sum()),
            "overproduction_qty": int(clean["overproduction_qty"].sum()),
            "defect_qty": int(clean["defect_qty"].sum()),
        },
    }


def store_options(frame: pd.DataFrame) -> list[dict[str, str]]:
    stores = frame[["store_id", "store_name"]].drop_duplicates().sort_values("store_name")
    return [{"store_id": str(row.store_id), "store_name": str(row.store_name)} for row in stores.itertuples()]


def top_losses(frame: pd.DataFrame, limit: int = 7) -> list[dict[str, Any]]:
    grouped = frame.groupby(["sku_id", "sku_name"], as_index=False).agg(
        overproduction=("overproduction_value", "sum"),
        defect=("defect_value", "sum"),
        lost_margin=("lost_margin", "sum"),
        revenue=("revenue", "sum"),
        produced=("produced_qty", "sum"),
        overproduction_qty=("overproduction_qty", "sum"),
        defect_qty=("defect_qty", "sum"),
        lost_qty=("lost_sales_qty", "sum"),
        sales_qty=("sales_qty", "sum"),
        price=("price", "mean"),
        cost=("cost", "mean"),
    )
    grouped["total_loss"] = grouped["overproduction"] + grouped["defect"] + grouped["lost_margin"]
    grouped = grouped.sort_values("total_loss", ascending=False).head(limit)
    return [{key: scalar(value) for key, value in record.items()} for record in grouped.to_dict("records")]


def dashboard_payload(store_id: str) -> dict[str, Any]:
    raw, source, updated_at = repository.snapshot()
    clean = normalize_frame(raw)
    clean = selected_frame(clean, store_id)
    raw_selected = selected_frame(raw, store_id)
    clean = add_baselines(clean)
    max_date = clean["date"].max()
    if pd.isna(max_date):
        raise HTTPException(status_code=422, detail="В наборе нет строк с корректными датами.")
    current_start = max_date - pd.Timedelta(days=29)
    previous_start = max_date - pd.Timedelta(days=59)
    current = clean.loc[clean["date"].between(current_start, max_date)].copy()
    previous = clean.loc[clean["date"].between(previous_start, current_start - pd.Timedelta(days=1))].copy()
    summary = summarize(current)
    prior = summarize(previous)
    over_trend = percent_change(summary["overproduction_value"], prior["overproduction_value"])
    lost_trend = percent_change(summary["lost_margin"], prior["lost_margin"])
    availability_trend = round(summary["availability"] - prior["availability"], 1) if len(previous) else None
    wape_trend = round(summary["wape"] - prior["wape"], 1) if len(previous) else None
    daily = current.groupby("date", as_index=False).agg(
        sales=("revenue", "sum"),
        overproduction=("overproduction_value", "sum"),
        defect=("defect_value", "sum"),
    ).sort_values("date")
    daily["writeoffs"] = daily["overproduction"] + daily["defect"]
    audit = build_audit(raw_selected, clean)
    return {
        "store_id": store_id,
        "source": source,
        "updated_at": updated_at.isoformat(),
        "period": {
            "start": current_start.strftime("%Y-%m-%d"),
            "end": max_date.strftime("%Y-%m-%d"),
            "label": f"{current_start.strftime('%d.%m.%Y')} — {max_date.strftime('%d.%m.%Y')}",
        },
        "kpis": {
            "overproduction": {
                "value": round(summary["overproduction_value"], 2),
                "percent": round(summary["overproduction_pct"], 1),
                "trend": over_trend,
                "trend_unit": "%",
                "trend_good": over_trend is not None and over_trend <= 0,
            },
            "lost_margin": {
                "value": round(summary["lost_margin"], 2),
                "trend": lost_trend,
                "trend_unit": "%",
                "trend_good": lost_trend is not None and lost_trend <= 0,
            },
            "availability": {
                "value": round(summary["availability"], 1),
                "trend": availability_trend,
                "trend_unit": "п. п.",
                "trend_good": availability_trend is not None and availability_trend >= 0,
            },
            "wape": {
                "value": round(summary["wape"], 1),
                "trend": wape_trend,
                "trend_unit": "п. п.",
                "trend_good": wape_trend is not None and wape_trend <= 0,
            },
        },
        "extra": {
            "bias": round(summary["bias"], 1),
            "defect_value": round(summary["defect_value"], 2),
            "total_writeoffs": round(summary["overproduction_value"] + summary["defect_value"], 2),
            "revenue": round(summary["revenue"], 2),
            "lost_qty": int(summary["lost_qty"]),
            "evaluated_rows": int(summary["evaluated_rows"]),
        },
        "daily": [
            {
                "date": row.date.strftime("%Y-%m-%d"),
                "label": row.date.strftime("%d.%m"),
                "sales": round(float(row.sales), 2),
                "writeoffs": round(float(row.writeoffs), 2),
            }
            for row in daily.itertuples()
        ],
        "top_losses": top_losses(current),
        "audit": audit,
    }


def calculate_forecast(clean: pd.DataFrame, target: pd.Timestamp) -> dict[str, Any]:
    items = []
    for (store_id, sku_id), group in clean.groupby(["store_id", "sku_id"], sort=False):
        group = group.sort_values("date")
        history = group.loc[group["date"] < target].copy()
        if history.empty:
            continue
        latest = history.iloc[-1]
        baseline, weekday_median, momentum, valid, base_sample = demand_baseline(history, target)
        forecast_qty = max(0, int(round(baseline)))
        price = float(latest["price"])
        cost = float(latest["cost"])
        markdown = float(latest["markdown_price"])
        underage = max(0.0, price - cost)
        overage = max(0.0, cost - markdown)
        denominator = underage + overage
        raw_ratio = underage / denominator if denominator > 0 else 0.5
        critical_ratio = float(np.clip(raw_ratio, 0.05, 0.95))
        if len(base_sample) >= 2:
            residuals = base_sample["sales_qty"] - float(base_sample["sales_qty"].median())
            mad = float((residuals - residuals.median()).abs().median())
            sigma = max(1.2, 1.4826 * mad, math.sqrt(max(1.0, baseline)) * 0.75)
        else:
            sigma = max(1.5, math.sqrt(max(1.0, baseline)))
        sigma = min(sigma, baseline * 0.85 + 5)
        quantile = max(0.0, baseline + NormalDist().inv_cdf(critical_ratio) * sigma)
        recommended = int(math.ceil(quantile)) if len(valid) >= 4 else 0
        stockout_days = int((history["stockout_flag"] == 1).sum())
        stockout_share = stockout_days / len(history) if len(history) else 1.0
        volatility = sigma / max(1.0, baseline)
        confidence_score = int(round(np.clip(44 + min(len(valid), 50) * 0.85 - stockout_share * 24 - min(volatility, 1.0) * 15, 20, 96)))
        if len(valid) < 4:
            confidence_score = 20
        confidence = "Высокая" if confidence_score >= 78 else "Средняя" if confidence_score >= 58 else "Низкая"
        safety = recommended - forecast_qty
        weekday_name = WEEKDAYS[target.weekday()]
        momentum_text = number(momentum, 2)
        explanation = (
            f"Спрос на {weekday_name}: медиана обычных продаж — {number(weekday_median, 1)} шт. "
            f"Последние 14 дней к предыдущим 14 дням дают коэффициент динамики {momentum_text}. "
            f"Итого базовый прогноз: {number(weekday_median, 1)} × {momentum_text} = {forecast_qty} шт.\n\n"
            f"Недопродажа одной единицы стоит Cu = {money(price)} − {money(cost)} = {money(underage)} упущенной маржи. "
            f"Излишек стоит Co = {money(cost)} − {money(markdown)} = {money(overage)}. "
            f"Критическая доля Cu / (Cu + Co) = {number(raw_ratio * 100, 1)}%. "
            f"Для расчёта запаса использована доля {number(critical_ratio * 100, 1)}%: рекомендация соответствует этому квантили распределения спроса, а не просто среднему.\n\n"
            f"Расчётный запас к медиане: {safety:+d} шт.; рекомендуемый выпуск — {recommended} шт. "
            f"Из обучения исключено дней с дефицитом: {stockout_days}. Это предотвращает ошибочное занижение спроса по неполным продажам."
        )
        if len(valid) < 4:
            explanation = "Недостаточно дней без дефицита для надёжного расчёта. Рекомендация временно обнулена. Загрузите историю продаж и убедитесь, что признаки дефицита заполнены корректно."
        expected_sales = min(forecast_qty, recommended)
        expected_margin = expected_sales * underage - max(0, recommended - forecast_qty) * cost
        items.append({
            "key": f"{store_id}:{sku_id}",
            "store_id": str(store_id),
            "store_name": str(latest["store_name"]),
            "sku_id": str(sku_id),
            "sku_name": str(latest["sku_name"]),
            "category": str(latest["category"]),
            "price": round(price, 2),
            "cost": round(cost, 2),
            "markdown_price": round(markdown, 2),
            "forecast_qty": forecast_qty,
            "recommended_qty": recommended,
            "approved_qty": recommended,
            "adjustment_reason": "Без корректировки",
            "confidence": confidence,
            "confidence_score": confidence_score,
            "history_days": int(len(valid)),
            "stockout_excluded": stockout_days,
            "weekday_median": round(weekday_median, 2),
            "momentum": round(momentum, 3),
            "underage_cost": round(underage, 2),
            "overage_cost": round(overage, 2),
            "critical_ratio": round(critical_ratio, 4),
            "safety_qty": safety,
            "batch_cost": round(recommended * cost, 2),
            "expected_revenue": round(forecast_qty * price, 2),
            "expected_margin": round(expected_margin, 2),
            "explanation": explanation,
        })
    category_order = {"Хлеб": 1, "Выпечка": 2, "Пироги": 3, "Десерты": 4}
    items.sort(key=lambda item: (item["store_name"], category_order.get(item["category"], 9), item["sku_name"]))
    totals = {
        "forecast_qty": int(sum(item["forecast_qty"] for item in items)),
        "recommended_qty": int(sum(item["recommended_qty"] for item in items)),
        "batch_cost": round(sum(item["approved_qty"] * item["cost"] for item in items), 2),
        "expected_revenue": round(sum(item["expected_revenue"] for item in items), 2),
        "expected_margin": round(sum(item["expected_margin"] for item in items), 2),
    }
    return {
        "store_id": "all",
        "target_date": target.strftime("%Y-%m-%d"),
        "target_date_label": date_label(target, with_weekday=True),
        "items": items,
        "totals": totals,
    }


def local_copilot(question: str, clean: pd.DataFrame) -> str:
    clean = add_baselines(clean)
    max_date = clean["date"].max()
    current = clean.loc[clean["date"].between(max_date - pd.Timedelta(days=29), max_date)].copy()
    week = clean.loc[clean["date"].between(max_date - pd.Timedelta(days=6), max_date)].copy()
    summary = summarize(current)
    leaders = top_losses(current, limit=5)
    query = question.lower()
    lines = []
    if any(word in query for word in ("вывести", "убрать", "исключить", "меню")):
        grouped = current.groupby("sku_name", as_index=False).agg(
            contribution=("revenue", "sum"),
            cost_of_sales=("sales_qty", "sum"),
            overproduction=("overproduction_value", "sum"),
            defect=("defect_value", "sum"),
            produced=("produced_qty", "sum"),
            sales=("sales_qty", "sum"),
            price=("price", "mean"),
            cost=("cost", "mean"),
        )
        grouped["contribution"] = grouped["sales"] * (grouped["price"] - grouped["cost"]) - grouped["overproduction"] - grouped["defect"]
        grouped["writeoff_rate"] = (grouped["overproduction"] + grouped["defect"]) / grouped["produced"].clip(lower=1) * 100
        candidates = grouped.sort_values("contribution").head(4)
        lines = [
            "### Кандидаты на пересмотр меню",
            f"За 30 дней полная сумма списаний — **{money(summary['overproduction_value'] + summary['defect_value'])}**. Решение об исключении стоит принимать по маржинальному вкладу, а не только по списаниям.",
        ]
        for row in candidates.itertuples():
            action = "сократить выпуск и провести тест без позиции" if row.contribution < 0 else "сначала снизить партию и проверить спрос по дням недели"
            lines.append(f"- **{row.sku_name}**: вклад {money(row.contribution)}, списания и брак {money(row.overproduction + row.defect)}. Рекомендация — {action}.")
        lines.append("Перед окончательным выводом из меню проведите двухнедельный тест: положительный вклад других позиций не должен пострадать из-за переключения спроса.")
    elif any(word in query for word in ("дефицит", "налич", "недопрод", "полк")):
        lost = float(week["lost_margin"].sum())
        lost_qty = int(week["lost_sales_qty"].sum())
        demand = float(week["demand_qty"].sum())
        availability = 100 - float(week["lost_sales_qty"].sum()) / demand * 100 if demand else 100.0
        stockout_leaders = week.groupby("sku_name", as_index=False).agg(lost_margin=("lost_margin", "sum"), lost_qty=("lost_sales_qty", "sum")).sort_values("lost_margin", ascending=False).head(5)
        lines = [
            "### Дефицит за последние 7 дней",
            f"Период: **{(max_date - pd.Timedelta(days=6)).strftime('%d.%m.%Y')} — {max_date.strftime('%d.%m.%Y')}**. Не продано **{lost_qty} шт.**, упущенная маржа — **{money(lost)}**. Доступность по единицам спроса — **{number(availability, 1)}%**.",
        ]
        for row in stockout_leaders.itertuples():
            lines.append(f"- **{row.sku_name}**: {int(row.lost_qty)} шт., {money(row.lost_margin)} упущенной маржи.")
        lines.append("В прогнозе такие дни исключены из обучающей выборки. Увеличивайте выпуск только по позициям с повторяющимся дефицитом в один и тот же день недели.")
    elif any(word in query for word in ("прогноз", "выпуск", "завтра", "партия")):
        forecast = calculate_forecast(clean, max_date + pd.Timedelta(days=1))
        largest = sorted(forecast["items"], key=lambda item: item["recommended_qty"], reverse=True)[:6]
        lines = [
            f"### План на {date_label(max_date + pd.Timedelta(days=1), with_weekday=True)}",
            f"Рекомендованный выпуск — **{forecast['totals']['recommended_qty']} шт.**, себестоимость — **{money(forecast['totals']['batch_cost'])}**. Базовый прогноз спроса — **{forecast['totals']['forecast_qty']} шт.**",
        ]
        for item in largest:
            lines.append(f"- **{item['sku_name']}**, {item['store_name']}: {item['recommended_qty']} шт.; прогноз {item['forecast_qty']} шт., уверенность {item['confidence'].lower()}.")
        lines.append("Перед отправкой на производство проверьте акции, погоду и локальные события: эти факторы не содержатся в текущем наборе данных.")
    elif any(word in query for word in ("списан", "перепроизвод", "брак")):
        lines = [
            "### Разбор списаний за 30 дней",
            f"Перепроизводство: **{money(summary['overproduction_value'])}**, или **{number(summary['overproduction_pct'], 1)}%** от выпуска в штуках. Отдельно брак: **{money(summary['defect_value'])}**.",
        ]
        for row in leaders:
            writeoffs = float(row["overproduction"]) + float(row["defect"])
            lines.append(f"- **{row['sku_name']}**: перепроизводство {money(row['overproduction'])}, брак {money(row['defect'])}, всего {money(writeoffs)}.")
        lines.append("Сначала корректируйте крупнейшие регулярные остатки. Брак не следует компенсировать увеличением выпуска: для него нужен отдельный разбор технологии и смен.")
    else:
        total = summary["overproduction_value"] + summary["defect_value"] + summary["lost_margin"]
        lines = [
            "### Где сеть теряет маржу",
            f"За последние 30 дней суммарный экономический урон — **{money(total)}**: перепроизводство **{money(summary['overproduction_value'])}**, брак **{money(summary['defect_value'])}**, дефицит **{money(summary['lost_margin'])}**.",
        ]
        for row in leaders[:4]:
            lines.append(f"- **{row['sku_name']}**: {money(row['total_loss'])}. Из них списания и брак {money(float(row['overproduction']) + float(row['defect']))}, дефицит {money(row['lost_margin'])}.")
        biggest = leaders[0] if leaders else None
        if biggest:
            lines.append(f"Первый шаг — пересмотреть выпуск позиции **{biggest['sku_name']}**: это крупнейший источник потерь за период. WAPE прогноза — **{number(summary['wape'], 1)}%**, смещение — **{number(summary['bias'], 1)}%**.")
    return "\n".join(lines)


def external_copilot(payload: CopilotRequest, clean: pd.DataFrame, store_name: str) -> str:
    base_url = (payload.base_url or "https://api.moonshot.cn/v1").strip().rstrip("/")
    if not base_url.startswith(("https://", "http://")):
        raise HTTPException(status_code=422, detail="Адрес модели должен начинаться с https:// или http://.")
    url = base_url if base_url.endswith("/chat/completions") else f"{base_url}/chat/completions"
    max_date = clean["date"].max()
    current = clean.loc[clean["date"].between(max_date - pd.Timedelta(days=29), max_date)]
    summary = summarize(add_baselines(clean).loc[lambda frame: frame["date"].between(max_date - pd.Timedelta(days=29), max_date)])
    leaders = top_losses(current, limit=5)
    context = {
        "точка": store_name,
        "период": f"{(max_date - pd.Timedelta(days=29)).strftime('%d.%m.%Y')} — {max_date.strftime('%d.%m.%Y')}",
        "выручка_руб": round(summary["revenue"], 2),
        "перепроизводство_руб": round(summary["overproduction_value"], 2),
        "перепроизводство_процент": round(summary["overproduction_pct"], 2),
        "брак_руб": round(summary["defect_value"], 2),
        "упущенная_маржа_руб": round(summary["lost_margin"], 2),
        "доступность_процент": round(summary["availability"], 2),
        "вape_процент": round(summary["wape"], 2),
        "смещение_процент": round(summary["bias"], 2),
        "крупнейшие_потери": leaders,
    }
    system_prompt = (
        "Ты финансовый аналитик пекарен в системе «Точный замес». Отвечай только на русском языке. "
        "Используй только приложенные числа, не выдумывай факты. Дай краткий вывод, 3–5 конкретных рекомендаций "
        "и точные суммы в рублях. Разделяй перепроизводство, брак и упущенную маржу от дефицита. "
        "Оформляй ответ в Markdown без вступлений о своей роли."
    )
    body = {
        "model": (payload.model or "moonshot-v1-8k").strip(),
        "temperature": 0.2,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": f"Данные: {context}\n\nВопрос владельца: {payload.question.strip()}"},
        ],
    }
    try:
        response = requests.post(
            url,
            headers={"Authorization": f"Bearer {payload.api_key.strip()}", "Content-Type": "application/json"},
            json=body,
            timeout=45,
        )
        if response.status_code >= 400:
            logger.warning("Сервис модели вернул статус %s", response.status_code)
            raise HTTPException(status_code=502, detail="Сервис модели отклонил запрос. Проверьте ключ, адрес и название модели.")
        data = response.json()
        answer = data["choices"][0]["message"]["content"]
        if not isinstance(answer, str) or not answer.strip():
            raise ValueError("Пустой ответ")
        return answer.strip()
    except HTTPException:
        raise
    except requests.Timeout as exc:
        raise HTTPException(status_code=504, detail="Модель не ответила за 45 секунд. Повторите запрос или используйте встроенную аналитику.") from exc
    except (requests.RequestException, ValueError, KeyError, IndexError, TypeError) as exc:
        logger.warning("Не удалось получить ответ модели: %s", type(exc).__name__)
        raise HTTPException(status_code=502, detail="Не удалось получить корректный ответ модели. Проверьте настройки подключения.") from exc


@app.get("/", include_in_schema=False)
def index(request: Request) -> Response:
    return templates.TemplateResponse(request=request, name="index.html", context={})


@app.get("/api/init")
def initialize() -> dict[str, Any]:
    raw, source, updated_at = repository.snapshot()
    clean = normalize_frame(raw)
    audit = build_audit(raw, clean)
    max_date = clean["date"].max()
    return {
        "stores": store_options(clean),
        "rows": int(len(raw)),
        "sku_count": int(clean["sku_id"].nunique()),
        "start_date": clean["date"].min().strftime("%Y-%m-%d"),
        "end_date": max_date.strftime("%Y-%m-%d"),
        "target_date": (max_date + pd.Timedelta(days=1)).strftime("%Y-%m-%d"),
        "target_date_label": date_label(max_date + pd.Timedelta(days=1), with_weekday=True),
        "quality": audit["quality"],
        "source": source,
        "updated_at": updated_at.isoformat(),
    }


@app.get("/api/dashboard")
def dashboard(store_id: str = Query(default="all")) -> dict[str, Any]:
    return dashboard_payload(store_id)


@app.get("/api/forecast")
def forecast(store_id: str = Query(default="all"), target_date: Optional[str] = Query(default=None)) -> dict[str, Any]:
    raw, _, _ = repository.snapshot()
    clean = selected_frame(normalize_frame(raw), store_id)
    max_date = clean["date"].max()
    try:
        target = pd.Timestamp(target_date).normalize() if target_date else max_date + pd.Timedelta(days=1)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail="Укажите дату плана в формате ГГГГ-ММ-ДД.") from exc
    if pd.isna(target):
        raise HTTPException(status_code=422, detail="Укажите корректную дату плана.")
    if target <= clean["date"].min():
        raise HTTPException(status_code=422, detail="Для прогноза нужна история хотя бы за один день до выбранной даты.")
    result = calculate_forecast(clean, target)
    result["store_id"] = store_id
    return result


@app.post("/api/ai-copilot")
def ai_copilot(payload: CopilotRequest) -> dict[str, Any]:
    if not payload.question.strip():
        raise HTTPException(status_code=422, detail="Введите вопрос аналитику.")
    raw, _, _ = repository.snapshot()
    clean = selected_frame(normalize_frame(raw), payload.store_id)
    store_name = "Все точки сети" if payload.store_id == "all" else str(clean["store_name"].iloc[0])
    if payload.api_key and payload.api_key.strip():
        answer = external_copilot(payload, clean, store_name)
        mode = "llm"
        mode_label = "Внешняя языковая модель"
    else:
        answer = local_copilot(payload.question, clean)
        mode = "local"
        mode_label = "Встроенная аналитика по данным"
    return {
        "answer": answer,
        "mode": mode,
        "mode_label": mode_label,
        "store_id": payload.store_id,
        "generated_at": datetime.now().isoformat(),
    }


@app.get("/api/csv-template")
def csv_template() -> Response:
    output = io.StringIO()
    writer = csv.writer(output, delimiter=";", lineterminator="\n")
    columns = REQUIRED_COLUMNS + OPTIONAL_COLUMNS
    writer.writerow(columns)
    raw, _, _ = repository.snapshot()
    sample_date = (pd.to_datetime(raw["date"]).max() + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    writer.writerow([sample_date, "lenina", "Пекарня на Ленина, 42", "borodinsky", "Бородинский хлеб", "Хлеб", 110, 48, 25, 45, 48, 2, 1, 0, 45, 0])
    writer.writerow([sample_date, "lenina", "Пекарня на Ленина, 42", "croissant", "Круассан сливочный", "Выпечка", 180, 72, 35, 38, 38, 0, 0, 1, 43, 5])
    content = "\ufeff" + output.getvalue()
    return Response(
        content=content.encode("utf-8"),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="shablon_tochny_zames.csv"'},
    )


@app.post("/api/upload-csv")
async def upload_csv(file: UploadFile = File(...)) -> dict[str, Any]:
    filename = Path(file.filename or "данные.csv").name
    if not filename.lower().endswith(".csv"):
        raise HTTPException(status_code=422, detail="Выберите файл в формате CSV.")
    content = await file.read(MAX_CSV_SIZE + 1)
    if len(content) > MAX_CSV_SIZE:
        raise HTTPException(status_code=413, detail="Размер файла превышает 10 МБ.")
    if not content:
        raise HTTPException(status_code=422, detail="Загруженный файл пуст.")
    decoded = None
    for encoding in ("utf-8-sig", "cp1251"):
        try:
            decoded = content.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    if decoded is None:
        raise HTTPException(status_code=422, detail="Не удалось прочитать файл. Используйте кодировку UTF-8 или Windows-1251.")
    try:
        frame = pd.read_csv(io.StringIO(decoded), sep=None, engine="python")
    except Exception as exc:
        raise HTTPException(status_code=422, detail="Не удалось разобрать CSV. Проверьте разделители, кавычки и структуру строк.") from exc
    if frame.empty or len(frame) > 200000:
        raise HTTPException(status_code=422, detail="Файл должен содержать от 1 до 200 000 строк данных.")
    missing_columns = [column for column in REQUIRED_COLUMNS if column not in frame.columns]
    if missing_columns:
        labels = ", ".join(missing_columns)
        raise HTTPException(status_code=422, detail=f"Не хватает обязательных колонок: {labels}. Скачайте шаблон и сверьте структуру.")
    for column in REQUIRED_COLUMNS + OPTIONAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = np.nan
    frame = frame[REQUIRED_COLUMNS + OPTIONAL_COLUMNS].copy()
    for column in ("store_id", "sku_id", "date"):
        empty = frame[column].isna() | (frame[column].astype(str).str.strip() == "")
        if empty.any():
            raise HTTPException(status_code=422, detail=f"Колонка {COLUMN_LABELS[column]} содержит пустые значения в строках: {', '.join(map(str, (np.flatnonzero(empty) + 2)[:8]))}.")
    parsed_dates = parse_date_values(frame["date"])
    if parsed_dates.isna().any():
        rows = ", ".join(map(str, (np.flatnonzero(parsed_dates.isna()) + 2)[:8]))
        raise HTTPException(status_code=422, detail=f"Не удалось распознать даты в строках: {rows}. Используйте формат ГГГГ-ММ-ДД.")
    frame["date"] = parsed_dates
    for column in NUMERIC_COLUMNS:
        original = frame[column]
        converted = pd.to_numeric(original, errors="coerce")
        invalid = converted.isna() & original.notna() & (original.astype(str).str.strip() != "")
        if invalid.any():
            rows = ", ".join(map(str, (np.flatnonzero(invalid) + 2)[:8]))
            raise HTTPException(status_code=422, detail=f"Некорректные числа в колонке «{COLUMN_LABELS[column]}», строки: {rows}.")
        if column not in ("stockout_flag",) and (converted.dropna() < 0).any():
            raise HTTPException(status_code=422, detail=f"Колонка «{COLUMN_LABELS[column]}» не может содержать отрицательные значения.")
        frame[column] = converted
    invalid_flags = frame["stockout_flag"].dropna().loc[lambda values: ~values.isin([0, 1])]
    if not invalid_flags.empty:
        raise HTTPException(status_code=422, detail="Признак дефицита должен содержать только 0 или 1.")
    duplicates = frame.duplicated(subset=["date", "store_id", "sku_id"], keep=False)
    if duplicates.any():
        raise HTTPException(status_code=422, detail=f"Обнаружено {int(duplicates.sum())} повторяющихся строк для сочетания даты, точки и позиции. Удалите дубли перед загрузкой.")
    frame["store_id"] = frame["store_id"].astype(str).str.strip()
    frame["sku_id"] = frame["sku_id"].astype(str).str.strip()
    frame = frame.sort_values(["date", "store_id", "sku_id"]).reset_index(drop=True)
    repository.replace(frame, f"Загруженный CSV: {filename}")
    clean = normalize_frame(frame)
    audit = build_audit(frame, clean)
    return {
        "message": f"Файл загружен: {len(frame)} строк.",
        "rows": int(len(frame)),
        "quality": audit["quality"],
        "stores": store_options(clean),
        "source": f"Загруженный CSV: {filename}",
    }


@app.exception_handler(Exception)
async def unexpected_error(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Непредвиденная ошибка при обработке %s", request.url.path)
    return JSONResponse(status_code=500, content={"detail": "Внутренняя ошибка расчёта. Проверьте данные и повторите запрос."})
