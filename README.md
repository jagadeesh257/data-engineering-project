# data-engineering-project
NutriPulse AI – LiveSmart is a global real-time health &amp; food analytics platform. Track heartbeats, calories, hydration, and food freshness. Healthy/Unhealthy food classification, OTT-style dashboard, multi-user support, live map, and full data engineering pipeline with Kafka, Spark, MongoDB, and WebSocket.
import json
import os
from datetime import datetime

import psycopg2
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaProducer
from pydantic import BaseModel, Field


app = FastAPI(
    title="HealthStreamX API",
    version="1.0.0",
    description="Real-Time Health Data Engineering Platform"
)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "food_events"


producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value:
        json.dumps(value).encode("utf-8")
)


def get_db():

    return psycopg2.connect(
        host="localhost",
        port=5432,
        database="healthstreamx",
        user="health",
        password="health"
    )


class FoodEvent(BaseModel):

    user_id: str

    food_name: str

    calories: float = Field(ge=0)

    carbohydrates: float = Field(ge=0)

    protein: float = Field(ge=0)

    fat: float = Field(ge=0)

    sugar: float = Field(ge=0)

    fiber: float = Field(ge=0)

    event_time: datetime


@app.get("/")
def root():

    return {
        "application": "HealthStreamX",
        "status": "running"
    }


@app.get("/api/health")
def health():

    return {
        "backend": "online",
        "kafka": "connected",
        "database": "PostgreSQL"
    }


@app.post("/api/food")
def create_food_event(event: FoodEvent):

    try:

        data = event.model_dump(mode="json")

        future = producer.send(
            KAFKA_TOPIC,
            value=data,
            key=event.user_id.encode()
        )

        metadata = future.get(timeout=10)

        return {
            "status": "success",
            "message": "Food event streamed successfully",
            "topic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset
        }

    except Exception as error:

        raise HTTPException(
            status_code=500,
            detail=str(error)
        )


@app.get("/api/metrics/{user_id}")
def get_metrics(user_id: str):

    connection = get_db()

    cursor = connection.cursor()

    cursor.execute(
        """
        SELECT
            window_start,
            window_end,
            total_calories,
            total_sugar,
            total_protein,
            total_carbs,
            health_score,
            risk_level
        FROM health_metrics
        WHERE user_id = %s
        ORDER BY window_start DESC
        LIMIT 50
        """,
        (user_id,)
    )

    rows = cursor.fetchall()

    cursor.close()
    connection.close()

    result = []

    for row in rows:

        result.append({
            "window_start": row[0],
            "window_end": row[1],
            "total_calories": row[2],
            "total_sugar": row[3],
            "total_protein": row[4],
            "total_carbs": row[5],
            "health_score": row[6],
            "risk_level": row[7]
        })

    return result
