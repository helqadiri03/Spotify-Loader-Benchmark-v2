from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount
from airflow.operators.python import PythonOperator # <--- Use this instead of BashOperator
from kafka.admin import KafkaAdminClient, NewTopic
from datetime import datetime, timedelta
from kafka.errors import TopicAlreadyExistsError


def create_kafka_topic():
    admin_client = KafkaAdminClient(
        bootstrap_servers="kafka:29092",
        client_id='airflow'
    )
    topic_list = [NewTopic(name="playlist_row", num_partitions=3, replication_factor=1)]
    try:
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        print("Topic 'playlist_row' created successfully.")
    except TopicAlreadyExistsError:
        print("Topic 'playlist_row' already exists. Skipping.")
    finally:
        admin_client.close()

default_args = {
    'owner': 'hamza',
    'start_date': datetime(2026, 4, 26),
}

with DAG(
    'spotify_load_benchmark',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    # Task 1: Create Topic using Python (No Docker exec needed!)
    create_topic = PythonOperator(
        task_id='create_kafka_topic',
        python_callable=create_kafka_topic,
    )

    # Task 2: Run Producer
    run_producer = DockerOperator(
        task_id='run_spotify_producer',
        image='spotify-producer-img:latest',
        api_version='auto',
        auto_remove=True,
        mount_tmp_dir=False,
        command=['python', 'spotify_producer.py'],
        environment={
            'KAFKA_BOOTSTRAP_SERVERS': 'kafka:29092',
            'KAFKA_TOPIC': 'playlist_row',
            'DATA_FILE': '/app/data/challenge_set.json'
        },
        mounts=[Mount(source='/home/helqadiri/Desktop/manually-project/data', target='/app/data', type='bind', read_only=True)],
        network_mode='manually-project_default', # <--- Ensure this matches your docker network name
        dag=dag,
    )

    create_topic >> run_producer