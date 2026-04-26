from celery import Celery
import os

# Get broker URL from environment variable or use default
broker_url = os.environ.get('CELERY_BROKER_URL', 'redis://redis:6379/0')

app = Celery('tasks', broker=broker_url)

@app.task
def process_spotify_row(row_data):
    """
    This is a dummy task for now. 
    Later, you will add logic here to insert into Postgres.
    """
    print(f"Received data: {row_data}")
    return {"status": "processed"}