"""
Pydantic schemas for request/response validation.

Field names mirror the dbt marts models from Task 2/3
(dim_channels, dim_dates, fct_messages, fct_image_detections)
so API responses map cleanly onto the warehouse without renaming.
"""

from datetime import date, datetime
from typing import Optional
from pydantic import BaseModel, Field


# ---------------------------------------------------------------------
# Endpoint 1: GET /api/reports/top-products
# ---------------------------------------------------------------------
class TopProduct(BaseModel):
    term: str = Field(..., description="Extracted product/drug term or keyword")
    mention_count: int = Field(..., description="Number of messages mentioning this term")

    class Config:
        from_attributes = True


class TopProductsResponse(BaseModel):
    limit: int
    results: list[TopProduct]


# ---------------------------------------------------------------------
# Endpoint 2: GET /api/channels/{channel_name}/activity
# ---------------------------------------------------------------------
class ChannelActivityDaily(BaseModel):
    full_date: date = Field(..., description="Calendar date from dim_dates")
    message_count: int
    total_views: int
    avg_views: float

    class Config:
        from_attributes = True


class ChannelActivityResponse(BaseModel):
    channel_name: str
    channel_type: Optional[str] = None
    first_post_date: Optional[date] = None
    last_post_date: Optional[date] = None
    total_posts: int
    avg_views: float
    daily_activity: list[ChannelActivityDaily]


# ---------------------------------------------------------------------
# Endpoint 3: GET /api/search/messages
# ---------------------------------------------------------------------
class MessageSearchResult(BaseModel):
    message_id: int
    channel_name: str
    message_date: datetime
    message_text: str
    views: int
    forwards: int
    has_image: bool

    class Config:
        from_attributes = True


class MessageSearchResponse(BaseModel):
    query: str
    limit: int
    result_count: int
    results: list[MessageSearchResult]


# ---------------------------------------------------------------------
# Endpoint 4: GET /api/reports/visual-content
# ---------------------------------------------------------------------
class VisualContentStat(BaseModel):
    channel_name: str
    total_messages: int
    messages_with_image: int
    image_share_pct: float
    promotional_count: int
    product_display_count: int
    lifestyle_count: int
    other_count: int

    class Config:
        from_attributes = True


class VisualContentResponse(BaseModel):
    results: list[VisualContentStat]


# ---------------------------------------------------------------------
# Generic error response
# ---------------------------------------------------------------------
class ErrorResponse(BaseModel):
    detail: str
