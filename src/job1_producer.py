import os
import json
import time
import requests
from kafka import KafkaProducer
from datetime import datetime

API_KEY = os.getenv('TOMORROW_IO_API_KEY')
API_URL = "https://api.tomorrow.io/v4/timelines"

LOCATIONS = [
    {"name": "Almaty", "lat": 43.2220, "lon": 76.8512},
    {"name": "Astana", "lat": 51.1694, "lon": 71.4491},
    {"name": "Shymkent", "lat": 42.3417, "lon": 69.5901}
]

KAFKA_BROKER = "kafka:29092"
KAFKA_TOPIC = "raw_weather_events"

def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_block_ms=5000
    )

def fetch_weather_data(location):
    params = {
        "location": f"{location['lat']},{location['lon']}",
        "fields": ["temperature", "humidity", "windSpeed", "precipitationIntensity", "weatherCode"],
        "timesteps": ["current"],
        "units": "metric",
        "apikey": API_KEY
    }
    
    try:
        response = requests.get(API_URL, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        
        timeline = data['data']['timelines'][0]
        interval = timeline['intervals'][0]
        values = interval['values']
        
        message = {
            "location": location['name'],
            "timestamp": interval['startTime'],
            "temperature": values.get('temperature'),
            "humidity": values.get('humidity'),
            "wind_speed": values.get('windSpeed'),
            "precipitation": values.get('precipitationIntensity'),
            "weather_code": values.get('weatherCode'),
            "fetched_at": datetime.utcnow().isoformat()
        }
        
        return message
    
    except requests.exceptions.RequestException as e:
        print(f"Error fetching data for {location['name']}: {e}")
        return None

def run_producer(duration_minutes=60):

    producer = create_kafka_producer()
    print(f"Starting weather data producer for {duration_minutes} minutes...")
    
    start_time = time.time()
    end_time = start_time + (duration_minutes * 60)
    
    message_count = 0
    
    try:
        while time.time() < end_time:
            for location in LOCATIONS:
                weather_data = fetch_weather_data(location)
                
                if weather_data:
                    producer.send(KAFKA_TOPIC, weather_data)
                    message_count += 1
                    print(f"Sent message #{message_count}: {location['name']} - "
                          f"Temp: {weather_data['temperature']}°C, "
                          f"Humidity: {weather_data['humidity']}%")
                
                time.sleep(120)  
            
            time.sleep(60) 
    
    except KeyboardInterrupt:
        print("Producer stopped by user")
    
    finally:
        producer.flush()
        producer.close()
        print(f"Producer finished. Total messages sent: {message_count}")

if __name__ == "__main__":
    run_producer(duration_minutes=60)