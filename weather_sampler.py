import asyncio
import aiohttp
import aio_pika
import os
from datetime import datetime
from dotenv import load_dotenv
import json

load_dotenv()

API_KEY = os.getenv("API_KEY")
CITY = os.getenv("CITY")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")

async def fetch_weather():
    async with aiohttp.ClientSession() as session:
        url = f"http://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"
        async with session.get(url) as resp:
            data = await resp.json()
            timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            weather_data = {
                "city": CITY,
                "temperature": data["main"]["temp"],
                "humidity": data["main"]["humidity"],
                "description": data["weather"][0]["description"],
                "timestamp": timestamp
            }
            return weather_data

async def send_to_rabbit(weather_data):
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("weather_queue", durable=True)
        await channel.default_exchange.publish(
            aio_pika.Message(body=json.dumps(weather_data).encode()),
            routing_key=queue.name
        )

async def main():
    while True:
        weather = await fetch_weather()
        await send_to_rabbit(weather)
        await asyncio.sleep(3600)  # דגימה כל שעה

if __name__ == "__main__":
    asyncio.run(main())
