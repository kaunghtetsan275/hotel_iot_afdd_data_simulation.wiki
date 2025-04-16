# Module agent

Simulation agent.

A simulator for Indoor Air Quality (IAQ) sensors that generates and publishes simulated sensor data 
to RabbitMQ and Supabase. This class supports advanced data generation for temperature, humidity, 
CO2 levels, occupancy, and power consumption, and provides methods for publishing data to RabbitMQ 
and Supabase.

Fault Detection Agent 
 
Designed to facilitate fault detection in IoT-based hotel systems. 
It integrates with various services such as RabbitMQ, Supabase, and TimescaleDB to process sensor 
data, detect anomalies, and publish alerts. The class provides methods for initializing database 
connections, managing RabbitMQ exchanges and queues, subscribing to real-time updates, and 
detecting faults based on predefined or dynamically updated thresholds.

Key Features:
- Connects to TimescaleDB for storing and querying sensor data.
- Integrates with RabbitMQ for message consumption and alert publishing.
- Uses Supabase for managing fault thresholds and storing fault status.
- Supports real-time subscription to threshold updates via Supabase.
- Detects faults in indoor air quality (IAQ), power consumption, and occupancy sensors.
- Publishes alerts to RabbitMQ and Supabase when faults are detected.
- Provides default and customizable fault thresholds for various sensor types.
This class is designed to run continuously, consuming sensor data, detecting faults, and 
publishing alerts in real-time, making it suitable for IoT-based fault detection systems.

??? example "View Source"
        """ Simulation agent.

            A simulator for Indoor Air Quality (IAQ) sensors that generates and publishes simulated sensor data 

            to RabbitMQ and Supabase. This class supports advanced data generation for temperature, humidity, 

            CO2 levels, occupancy, and power consumption, and provides methods for publishing data to RabbitMQ 

            and Supabase.

            Fault Detection Agent 

            Designed to facilitate fault detection in IoT-based hotel systems. 

            It integrates with various services such as RabbitMQ, Supabase, and TimescaleDB to process sensor 

            data, detect anomalies, and publish alerts. The class provides methods for initializing database 

            connections, managing RabbitMQ exchanges and queues, subscribing to real-time updates, and 

            detecting faults based on predefined or dynamically updated thresholds.

            Key Features:

            - Connects to TimescaleDB for storing and querying sensor data.

            - Integrates with RabbitMQ for message consumption and alert publishing.

            - Uses Supabase for managing fault thresholds and storing fault status.

            - Supports real-time subscription to threshold updates via Supabase.

            - Detects faults in indoor air quality (IAQ), power consumption, and occupancy sensors.

            - Publishes alerts to RabbitMQ and Supabase when faults are detected.

            - Provides default and customizable fault thresholds for various sensor types.

            This class is designed to run continuously, consuming sensor data, detecting faults, and 

            publishing alerts in real-time, making it suitable for IoT-based fault detection systems.

        """

        __version__ = "1.0.0"

        __author__ = "Kaung Htet San :: Kevin"

        from .agent_simulation import IAQSensorSimulator

        from .agent_fault_detection import FaultDetectionAgent

        __all__ = ['IAQSensorSimulator', 'FaultDetectionAgent'] 

## Sub-modules

* [agent.agent_fault_detection](agent_fault_detection/)
* [agent.agent_simulation](agent_simulation/)

## Classes

### FaultDetectionAgent

```python3
class FaultDetectionAgent(
    
)
```

??? example "View Source"
        class FaultDetectionAgent:

            def __init__(self):

                # Configure logging

                logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

                # RabbitMQ connection parameters

                self.RABBITMQ_HOST = 'localhost' if config('ENVIRONMENT', default='local') == 'local' else config('RABBITMQ_HOST')

                self.EXCHANGE_NAME = config('EXCHANGE_NAME', default='hotel_iot')

                self.ALERT_EXCHANGE_NAME = config('ALERT_EXCHANGE_NAME', default='fault_alerts')

                # Initialize Supabase client

                self.SUPABASE_URL = config('SUPABASE_URL')

                self.SUPABASE_API_KEY = config('SUPABASE_API_KEY')

                self.supabase = create_client(self.SUPABASE_URL, self.SUPABASE_API_KEY)

                self.fault_thresholds = {} # Global variable to store current thresholds

                self.last_occupied = {} # In-memory state to track last occupancy time (for stuck occupied detection)

                # TimescaleDB connection

                self.DB_NAME = config('TIMESCALEDB_DATABASE')

                self.DB_USER = config('TIMESCALEDB_USER')

                self.DB_PASSWORD = config('TIMESCALEDB_PASSWORD')

                self.DB_PORT = config('TIMESCALEDB_PORT', default='5432')

                self.DB_HOST = config('TIMESCALEDB_HOST') if config('ENVIRONMENT', default='local') == 'docker' else 'localhost'

        

            def init_db_connection(self):

                self.conn = psycopg2.connect(

                    dbname=self.DB_NAME,

                    user=self.DB_USER,

                    password=self.DB_PASSWORD,

                    host=self.DB_HOST,

                    port=self.DB_PORT

                )

                self.cursor = self.conn.cursor()

                # Check if table named raw_data exists

                self.cursor.execute("SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'raw_data')")

                if self.cursor.fetchone()[0]:

                    logging.info("👾 TimescaleDB table 'raw_data' exists.")

                else:

                    logging.info("👾 TimescaleDB table 'raw_data' does not exist. Creating it...")

                    self.cursor.execute("""

                        CREATE TABLE raw_data (

                            id SERIAL PRIMARY KEY,

                            timestamp BIGINT NOT NULL,

                            datetime TIMESTAMP NOT NULL,

                            device_id VARCHAR(50) NOT NULL,

                            datapoint VARCHAR(50) NOT NULL,

                            value TEXT NOT NULL,

                            did INTEGER

                        )

                    """)

                    self.conn.commit()

                    logging.info("👾 TimescaleDB table 'raw_data' created.")

            def init_rabbitmq_connection(self) -> None:

                """

                Initializes the RabbitMQ connection and sets up the exchange channel.

                """

                # RabbitMQ connection

                self.connection = pika.BlockingConnection(pika.ConnectionParameters(self.RABBITMQ_HOST))

                self.channel = self.connection.channel()

                self.exchange = self.channel.exchange_declare(exchange=self.ALERT_EXCHANGE_NAME, exchange_type='topic')

        

            def insert_row_data(self, data) -> None:

                """

                Inserts processed row data into the raw_data database table.

                """

                insert_queries = []

                skipped_keys = ['datetime', 'device_id', 'id', 'sensor_type']

                timestamp = data["datetime"]

                for key in data.keys():

                    if key in skipped_keys:

                        continue

                    insert_queries.append((

                        int(datetime.fromisoformat(timestamp).timestamp()),

                        datetime.fromisoformat(timestamp),

                        data["device_id"],

                        key,

                        str(data[key]),

                        data["id"]

                    ))

                self.cursor.executemany(

                    """

                    INSERT INTO raw_data (timestamp, datetime, device_id, datapoint, value, did)

                    VALUES (%s, %s, %s, %s, %s, %s)

                    """,

                    insert_queries

                )

                self.conn.commit()

            def process_and_insert_data(self, data: Dict[str, Any]) -> None:

                """

                Processes incoming data and inserts it into the database if valid.

                """

                if not data.get("datetime"):

                    logging.info(" [!] No timestamp found in data.")

                    return

                try:

                    self.insert_row_data(data)

                except (TypeError, ValueError):

                    logging.error(" [!] Invalid IAQ sensor data received. Non-numeric values detected.")

                    return

                except Exception as e:

                    logging.error(f" [!] Error inserting data into TimescaleDB: {e}")

                    return

            def get_default_thresholds(self) -> dict:

                """Retrieve the default thresholds."""

                return {

                    'iaq': {

                        'temperature_low': 18,

                        'temperature_high': 26,

                        'humidity_low': 30,

                        'humidity_high': 60,

                        'co2_low': 400,

                        'co2_high': 1000

                    },

                    'power': {

                        'power_spike_threshold': 1

                    },

                    'occupancy': {

                        'stuck_occupied_timeout': 24

                    }

                }

            def get_initial_thresholds(self) -> dict:

                """

                Retrieve initial fault detection thresholds from Supabase or use defaults.

                """

                response = self.supabase.table('fault_thresholds').select('*').execute()

                if response.data:

                    logging.info("👾 Read thresholds from Supabase")

                    return self.process_threshold_data(response.data[0])

                else:

                    return self.get_default_thresholds()

            def process_threshold_data(self, record: dict) -> dict:

                """

                Processes threshold data from a record dictionary into a structured format.

                """

                return {

                    'iaq': {

                        'temperature_low': record.get('temperature_min'),

                        'temperature_high': record.get('temperature_max'),

                        'humidity_low': record.get('humidity_min'),

                        'humidity_high': record.get('humidity_max'),

                        'co2_low': record.get('co2_min'),

                        'co2_high': record.get('co2_max')

                    },

                    'power': {

                        'power_spike_threshold': record.get('power_kw_max')

                    },

                    'occupancy': {

                        'stuck_occupied_timeout': record.get('sensitivity_max')

                    }

                }

            async def setup_realtime_subscription(self) -> None:

                """

                Sets up a realtime subscription to monitor and handle table changes.

                """

                async_client = await create_async_client(config('SUPABASE_URL'), config('SUPABASE_API_KEY'))

                def handle_change(payload):

                    logging.info("👾 Threshold updated from somewhere else!")

                    if payload['event_type'] in ('INSERT', 'UPDATE'):

                        self.fault_thresholds = self.process_threshold_data(payload['new'])

                    elif payload['event_type'] == 'DELETE':

                        self.fault_thresholds = self.get_default_thresholds()

                channel = await async_client.channel('threshold_changes')\

                    .on_postgres_changes(

                        event='UPDATE',

                        schema='public',

                        table='fault_thresholds',

                        callback=handle_change

                    ).subscribe()

                logging.info("👾[✓] Realtime subscription active for threshold values.", async_client.realtime.is_connected)

                while True:

                    await asyncio.sleep(3600)

            def get_queues_for_exchange(self) -> list:

                """

                Retrieve the list of queue names bound to a specific RabbitMQ exchange.

                """

                rabbitmq_host = config('RABBITMQ_HOST')

                url = f'http://{rabbitmq_host}:15672/api/bindings'

                response = requests.get(url, auth=HTTPBasicAuth('guest', 'guest'))

                if response.status_code == 200:

                    bindings = response.json()

                    queues = [

                        binding['destination']

                        for binding in bindings

                        if binding['source'] == config('EXCHANGE_NAME') and binding['destination_type'] == 'queue'

                    ]

                    return queues

                else:

                    logging.error(f"Failed to fetch bindings: {response.status_code}")

                    return []

            def run_fault_detection(self) -> None:

                """

                Listens for sensor data messages and performs fault detection.

                """

                channel = self.connection.channel()

                channel.exchange_declare(exchange=self.EXCHANGE_NAME, exchange_type='topic', durable=True)

                result = channel.queue_declare(queue='', durable=True, exclusive=True)

                queue_name = result.method.queue

                channel.queue_bind(exchange=self.EXCHANGE_NAME, queue=queue_name, routing_key='#')

                logging.info("👾🐇 Waiting for sensor data...")

                def callback(ch, method, properties, body):

                    try:

                        data = json.loads(body.decode())

                        self.detect_faults(data, method.routing_key)

                    except Exception as e:

                        logging.error("[!] Error processing message:", e)

                channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)

                channel.start_consuming()

            def detect_faults(self, sensor_data, queue_name) -> None:

                """

                Detects faults in sensor data and publishes alerts if thresholds are exceeded.

                Args:

                    sensor_data (dict): A dictionary containing sensor data. Expected keys include:

                        - 'id' (str): The unique identifier for the data.

                        - 'device_id' (str): The unique identifier for the device.

                        - 'sensor_type' (str): The type of sensor (e.g., 'temperature', 'humidity', 'co2', 'power_meter', etc.).

                        - 'datetime' (str): The timestamp of the sensor data in ISO 8601 format.

                        - Additional keys depending on the sensor type (e.g., 'temperature', 'humidity', 'co2', 'power_meter', 'occupancy').

                    queue_name (str): The name of the queue to which alerts should be published.

                Returns:

                    None

                Behavior:

                    - For 'temperature', 'humidity', and 'co2' sensors:

                        - Checks if the values exceed predefined thresholds for indoor air quality (IAQ).

                        - Publishes alerts for high or low temperature, humidity, or high CO2 levels.

                        - Processes and inserts the sensor data, marking whether an IAQ fault was detected.

                    - For 'power_meter' sensors:

                        - Detects power spikes based on a predefined threshold.

                        - Publishes alerts for power spikes.

                        - Processes and inserts the sensor data, marking whether a power fault was detected.

                    - For 'online_status', 'occupancy_status', and 'sensitivity' sensors:

                        - Tracks room occupancy states and timestamps.

                        - Detects if a room has been marked as occupied for too long, indicating a potential sensor issue.

                        - Publishes alerts for stuck occupancy states.

                        - Processes and inserts the sensor data, marking whether an occupancy fault was detected.

                    - Logs warnings if incomplete sensor data is received.

                """

                did = sensor_data.get('id')

                device_id = sensor_data.get('device_id')

                sensor_type = sensor_data.get('sensor_type')

                timestamp = sensor_data.get('datetime')

                if not all([device_id, timestamp]):

                    logging.warning(" [!] Incomplete sensor data received.")

                    return

                if sensor_type in ['temperature', 'humidity', 'co2']:

                    iaq_fault = False

                    temperature = sensor_data.get('temperature')

                    humidity = sensor_data.get('humidity')

                    co2 = sensor_data.get('co2')

                    if temperature is not None:

                        if temperature > self.fault_thresholds['iaq']['temperature_high']:

                            self.publish_alert(queue_name, device_id, did, 'temperature_high', f'Temperature {temperature}°C exceeds threshold {self.fault_thresholds["iaq"]["temperature_high"]}°C', timestamp)

                        elif temperature < self.fault_thresholds['iaq']['temperature_low']:

                            self.publish_alert(queue_name, device_id, did, 'temperature_low', f'Temperature {temperature}°C is below threshold {self.fault_thresholds["iaq"]["temperature_low"]}°C', timestamp)

                    if humidity is not None:

                        if humidity > self.fault_thresholds['iaq']['humidity_high']:

                            self.publish_alert(queue_name, device_id, did, 'humidity_high', f'Humidity {humidity}% exceeds threshold {self.fault_thresholds["iaq"]["humidity_high"]}%', timestamp)

                        elif humidity < self.fault_thresholds['iaq']['humidity_low']:

                            self.publish_alert(queue_name, device_id, did, 'humidity_low', f'Humidity {humidity}% is below threshold {self.fault_thresholds["iaq"]["humidity_low"]}%', timestamp)

                    if co2 is not None:

                        if co2 > self.fault_thresholds['iaq']['co2_high']:

                            self.publish_alert(queue_name, device_id, did, 'co2_high', f'CO2 level {co2} ppm exceeds threshold {self.fault_thresholds["iaq"]["co2_high"]} ppm', timestamp)

                    self.process_and_insert_data(sensor_data)

                elif sensor_type == 'power_meter':

                    power_meter = sensor_data.get('power_meter')

                    if power_meter is not None:

                        # Simple power spike detection (can be enhanced with moving averages etc.)

                        if power_meter > self.fault_thresholds['power']['power_spike_threshold']:

                            logging.info(f"👾💥 Power spike detected: {power_meter} kW on device {device_id}")

                            self.publish_alert(queue_name, device_id, did, 'power_spike', f'Power consumption spiked to {power_meter} kW on device {device_id}', timestamp)

                    self.process_and_insert_data(sensor_data)

                elif sensor_type in ['online_status', 'occupancy_status', 'sensitivity']:

                    room_id = device_id.split('-')[2]

                    occupancy_state = sensor_data.get('occupancy')

                    if occupancy_state == 'occupied':

                        self.last_occupied[room_id] = datetime.strptime(timestamp, '%Y-%m-%dT%H:%M:%S.%f')

                    elif occupancy_state == 'unoccupied' and room_id in self.last_occupied:

                        del self.last_occupied[room_id] # Reset if unoccupied

                    # Detect if a room has been occupied for too long (potential sensor issue)

                    if room_id in self.last_occupied:

                        if (datetime.now() - self.last_occupied[room_id]).total_seconds() > self.fault_thresholds['occupancy']['stuck_occupied_timeout'] * 3600:

                            self.publish_alert(queue_name, device_id, did, 'stuck_occupied', f'Room has been occupied since {self.last_occupied[room_id]}', timestamp)

                    self.process_and_insert_data(sensor_data)

            def publish_to_rabbitmq(self, queue_name, alert_data) -> None:

                """

                Publishes alert data to a RabbitMQ queue.

                This method declares a queue with the specified queue name, binds it to the

                alert exchange using the routing key, and publishes the alert data to the queue.

                Args:

                    queue_name (str): The name of the queue to publish the alert data to.

                    alert_data (dict): The alert data to be published. It will be serialized to JSON format.

                Raises:

                    pika.exceptions.AMQPError: If there is an error during queue declaration, binding, or publishing.

                """

                routing_key = f'_{queue_name}'

                self.channel.queue_declare(queue=routing_key)

                self.channel.queue_bind(exchange=self.ALERT_EXCHANGE_NAME, queue=routing_key, routing_key=routing_key)

                self.channel.basic_publish(exchange=self.ALERT_EXCHANGE_NAME, routing_key=routing_key, body=json.dumps(alert_data))

            def publish_to_supabase(self, alert_data) -> None:

                """

                Publishes alert data to the Supabase table.

                Args:

                    alert_data (dict): A dictionary containing the alert data to be published.

                Returns:

                    None

                """

                try:

                    response = self.supabase.table('fault_status').insert(alert_data).execute()

                except Exception as e:

                    logging.error(f" [!] Error publishing to Supabase: {e}")

                    return

            def publish_alert(self,  queue_name, device_id, did, fault_type, message, timestamp) -> None:

                """

                Publishes an alert to RabbitMQ and Supabase.

                This method sends an alert message containing fault details to a specified

                RabbitMQ queue and also stores the alert data in Supabase for further processing

                or record-keeping.

                Args:

                    queue_name (str): The name of the RabbitMQ queue to publish the alert to.

                    device_id (str): The unique identifier of the device where the fault occurred.

                    did (str): The unique identifier for the detection instance.

                    fault_type (str): The type of fault detected (e.g., "temperature_fault").

                    message (str): A descriptive message providing details about the fault.

                    timestamp (str): The timestamp when the fault was detected.

                Returns:

                    None

                """

                alert_data = {

                    'device_id': device_id,

                    'fault_type': fault_type,

                    'status': 'open',

                    'message': message,

                    'detected_at': timestamp,

                    'did': did,

                }

                self.publish_to_rabbitmq(queue_name, alert_data)

                self.publish_to_supabase(alert_data)

------

#### Methods

    
#### detect_faults

```python3
def detect_faults(
    self,
    sensor_data,
    queue_name
) -> None
```

Detects faults in sensor data and publishes alerts if thresholds are exceeded.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| sensor_data | dict | A dictionary containing sensor data. Expected keys include:<br>- 'id' (str): The unique identifier for the data.<br>- 'device_id' (str): The unique identifier for the device.<br>- 'sensor_type' (str): The type of sensor (e.g., 'temperature', 'humidity', 'co2', 'power_meter', etc.).<br>- 'datetime' (str): The timestamp of the sensor data in ISO 8601 format.<br>- Additional keys depending on the sensor type (e.g., 'temperature', 'humidity', 'co2', 'power_meter', 'occupancy'). | None |
| queue_name | str | The name of the queue to which alerts should be published. | None |

**Returns:**

| Type | Description |
|---|---|
| None | None |

??? example "View Source"
            def detect_faults(self, sensor_data, queue_name) -> None:

                """

                Detects faults in sensor data and publishes alerts if thresholds are exceeded.

                Args:

                    sensor_data (dict): A dictionary containing sensor data. Expected keys include:

                        - 'id' (str): The unique identifier for the data.

                        - 'device_id' (str): The unique identifier for the device.

                        - 'sensor_type' (str): The type of sensor (e.g., 'temperature', 'humidity', 'co2', 'power_meter', etc.).

                        - 'datetime' (str): The timestamp of the sensor data in ISO 8601 format.

                        - Additional keys depending on the sensor type (e.g., 'temperature', 'humidity', 'co2', 'power_meter', 'occupancy').

                    queue_name (str): The name of the queue to which alerts should be published.

                Returns:

                    None

                Behavior:

                    - For 'temperature', 'humidity', and 'co2' sensors:

                        - Checks if the values exceed predefined thresholds for indoor air quality (IAQ).

                        - Publishes alerts for high or low temperature, humidity, or high CO2 levels.

                        - Processes and inserts the sensor data, marking whether an IAQ fault was detected.

                    - For 'power_meter' sensors:

                        - Detects power spikes based on a predefined threshold.

                        - Publishes alerts for power spikes.

                        - Processes and inserts the sensor data, marking whether a power fault was detected.

                    - For 'online_status', 'occupancy_status', and 'sensitivity' sensors:

                        - Tracks room occupancy states and timestamps.

                        - Detects if a room has been marked as occupied for too long, indicating a potential sensor issue.

                        - Publishes alerts for stuck occupancy states.

                        - Processes and inserts the sensor data, marking whether an occupancy fault was detected.

                    - Logs warnings if incomplete sensor data is received.

                """

                did = sensor_data.get('id')

                device_id = sensor_data.get('device_id')

                sensor_type = sensor_data.get('sensor_type')

                timestamp = sensor_data.get('datetime')

                if not all([device_id, timestamp]):

                    logging.warning(" [!] Incomplete sensor data received.")

                    return

                if sensor_type in ['temperature', 'humidity', 'co2']:

                    iaq_fault = False

                    temperature = sensor_data.get('temperature')

                    humidity = sensor_data.get('humidity')

                    co2 = sensor_data.get('co2')

                    if temperature is not None:

                        if temperature > self.fault_thresholds['iaq']['temperature_high']:

                            self.publish_alert(queue_name, device_id, did, 'temperature_high', f'Temperature {temperature}°C exceeds threshold {self.fault_thresholds["iaq"]["temperature_high"]}°C', timestamp)

                        elif temperature < self.fault_thresholds['iaq']['temperature_low']:

                            self.publish_alert(queue_name, device_id, did, 'temperature_low', f'Temperature {temperature}°C is below threshold {self.fault_thresholds["iaq"]["temperature_low"]}°C', timestamp)

                    if humidity is not None:

                        if humidity > self.fault_thresholds['iaq']['humidity_high']:

                            self.publish_alert(queue_name, device_id, did, 'humidity_high', f'Humidity {humidity}% exceeds threshold {self.fault_thresholds["iaq"]["humidity_high"]}%', timestamp)

                        elif humidity < self.fault_thresholds['iaq']['humidity_low']:

                            self.publish_alert(queue_name, device_id, did, 'humidity_low', f'Humidity {humidity}% is below threshold {self.fault_thresholds["iaq"]["humidity_low"]}%', timestamp)

                    if co2 is not None:

                        if co2 > self.fault_thresholds['iaq']['co2_high']:

                            self.publish_alert(queue_name, device_id, did, 'co2_high', f'CO2 level {co2} ppm exceeds threshold {self.fault_thresholds["iaq"]["co2_high"]} ppm', timestamp)

                    self.process_and_insert_data(sensor_data)

                elif sensor_type == 'power_meter':

                    power_meter = sensor_data.get('power_meter')

                    if power_meter is not None:

                        # Simple power spike detection (can be enhanced with moving averages etc.)

                        if power_meter > self.fault_thresholds['power']['power_spike_threshold']:

                            logging.info(f"👾💥 Power spike detected: {power_meter} kW on device {device_id}")

                            self.publish_alert(queue_name, device_id, did, 'power_spike', f'Power consumption spiked to {power_meter} kW on device {device_id}', timestamp)

                    self.process_and_insert_data(sensor_data)

                elif sensor_type in ['online_status', 'occupancy_status', 'sensitivity']:

                    room_id = device_id.split('-')[2]

                    occupancy_state = sensor_data.get('occupancy')

                    if occupancy_state == 'occupied':

                        self.last_occupied[room_id] = datetime.strptime(timestamp, '%Y-%m-%dT%H:%M:%S.%f')

                    elif occupancy_state == 'unoccupied' and room_id in self.last_occupied:

                        del self.last_occupied[room_id] # Reset if unoccupied

                    # Detect if a room has been occupied for too long (potential sensor issue)

                    if room_id in self.last_occupied:

                        if (datetime.now() - self.last_occupied[room_id]).total_seconds() > self.fault_thresholds['occupancy']['stuck_occupied_timeout'] * 3600:

                            self.publish_alert(queue_name, device_id, did, 'stuck_occupied', f'Room has been occupied since {self.last_occupied[room_id]}', timestamp)

                    self.process_and_insert_data(sensor_data)

    
#### get_default_thresholds

```python3
def get_default_thresholds(
    self
) -> dict
```

Retrieve the default thresholds.

??? example "View Source"
            def get_default_thresholds(self) -> dict:

                """Retrieve the default thresholds."""

                return {

                    'iaq': {

                        'temperature_low': 18,

                        'temperature_high': 26,

                        'humidity_low': 30,

                        'humidity_high': 60,

                        'co2_low': 400,

                        'co2_high': 1000

                    },

                    'power': {

                        'power_spike_threshold': 1

                    },

                    'occupancy': {

                        'stuck_occupied_timeout': 24

                    }

                }

    
#### get_initial_thresholds

```python3
def get_initial_thresholds(
    self
) -> dict
```

Retrieve initial fault detection thresholds from Supabase or use defaults.

??? example "View Source"
            def get_initial_thresholds(self) -> dict:

                """

                Retrieve initial fault detection thresholds from Supabase or use defaults.

                """

                response = self.supabase.table('fault_thresholds').select('*').execute()

                if response.data:

                    logging.info("👾 Read thresholds from Supabase")

                    return self.process_threshold_data(response.data[0])

                else:

                    return self.get_default_thresholds()

    
#### get_queues_for_exchange

```python3
def get_queues_for_exchange(
    self
) -> list
```

Retrieve the list of queue names bound to a specific RabbitMQ exchange.

??? example "View Source"
            def get_queues_for_exchange(self) -> list:

                """

                Retrieve the list of queue names bound to a specific RabbitMQ exchange.

                """

                rabbitmq_host = config('RABBITMQ_HOST')

                url = f'http://{rabbitmq_host}:15672/api/bindings'

                response = requests.get(url, auth=HTTPBasicAuth('guest', 'guest'))

                if response.status_code == 200:

                    bindings = response.json()

                    queues = [

                        binding['destination']

                        for binding in bindings

                        if binding['source'] == config('EXCHANGE_NAME') and binding['destination_type'] == 'queue'

                    ]

                    return queues

                else:

                    logging.error(f"Failed to fetch bindings: {response.status_code}")

                    return []

    
#### init_db_connection

```python3
def init_db_connection(
    self
)
```

??? example "View Source"
            def init_db_connection(self):

                self.conn = psycopg2.connect(

                    dbname=self.DB_NAME,

                    user=self.DB_USER,

                    password=self.DB_PASSWORD,

                    host=self.DB_HOST,

                    port=self.DB_PORT

                )

                self.cursor = self.conn.cursor()

                # Check if table named raw_data exists

                self.cursor.execute("SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'raw_data')")

                if self.cursor.fetchone()[0]:

                    logging.info("👾 TimescaleDB table 'raw_data' exists.")

                else:

                    logging.info("👾 TimescaleDB table 'raw_data' does not exist. Creating it...")

                    self.cursor.execute("""

                        CREATE TABLE raw_data (

                            id SERIAL PRIMARY KEY,

                            timestamp BIGINT NOT NULL,

                            datetime TIMESTAMP NOT NULL,

                            device_id VARCHAR(50) NOT NULL,

                            datapoint VARCHAR(50) NOT NULL,

                            value TEXT NOT NULL,

                            did INTEGER

                        )

                    """)

                    self.conn.commit()

                    logging.info("👾 TimescaleDB table 'raw_data' created.")

    
#### init_rabbitmq_connection

```python3
def init_rabbitmq_connection(
    self
) -> None
```

Initializes the RabbitMQ connection and sets up the exchange channel.

??? example "View Source"
            def init_rabbitmq_connection(self) -> None:

                """

                Initializes the RabbitMQ connection and sets up the exchange channel.

                """

                # RabbitMQ connection

                self.connection = pika.BlockingConnection(pika.ConnectionParameters(self.RABBITMQ_HOST))

                self.channel = self.connection.channel()

                self.exchange = self.channel.exchange_declare(exchange=self.ALERT_EXCHANGE_NAME, exchange_type='topic')

    
#### insert_row_data

```python3
def insert_row_data(
    self,
    data
) -> None
```

Inserts processed row data into the raw_data database table.

??? example "View Source"
            def insert_row_data(self, data) -> None:

                """

                Inserts processed row data into the raw_data database table.

                """

                insert_queries = []

                skipped_keys = ['datetime', 'device_id', 'id', 'sensor_type']

                timestamp = data["datetime"]

                for key in data.keys():

                    if key in skipped_keys:

                        continue

                    insert_queries.append((

                        int(datetime.fromisoformat(timestamp).timestamp()),

                        datetime.fromisoformat(timestamp),

                        data["device_id"],

                        key,

                        str(data[key]),

                        data["id"]

                    ))

                self.cursor.executemany(

                    """

                    INSERT INTO raw_data (timestamp, datetime, device_id, datapoint, value, did)

                    VALUES (%s, %s, %s, %s, %s, %s)

                    """,

                    insert_queries

                )

                self.conn.commit()

    
#### process_and_insert_data

```python3
def process_and_insert_data(
    self,
    data: Dict[str, Any]
) -> None
```

Processes incoming data and inserts it into the database if valid.

??? example "View Source"
            def process_and_insert_data(self, data: Dict[str, Any]) -> None:

                """

                Processes incoming data and inserts it into the database if valid.

                """

                if not data.get("datetime"):

                    logging.info(" [!] No timestamp found in data.")

                    return

                try:

                    self.insert_row_data(data)

                except (TypeError, ValueError):

                    logging.error(" [!] Invalid IAQ sensor data received. Non-numeric values detected.")

                    return

                except Exception as e:

                    logging.error(f" [!] Error inserting data into TimescaleDB: {e}")

                    return

    
#### process_threshold_data

```python3
def process_threshold_data(
    self,
    record: dict
) -> dict
```

Processes threshold data from a record dictionary into a structured format.

??? example "View Source"
            def process_threshold_data(self, record: dict) -> dict:

                """

                Processes threshold data from a record dictionary into a structured format.

                """

                return {

                    'iaq': {

                        'temperature_low': record.get('temperature_min'),

                        'temperature_high': record.get('temperature_max'),

                        'humidity_low': record.get('humidity_min'),

                        'humidity_high': record.get('humidity_max'),

                        'co2_low': record.get('co2_min'),

                        'co2_high': record.get('co2_max')

                    },

                    'power': {

                        'power_spike_threshold': record.get('power_kw_max')

                    },

                    'occupancy': {

                        'stuck_occupied_timeout': record.get('sensitivity_max')

                    }

                }

    
#### publish_alert

```python3
def publish_alert(
    self,
    queue_name,
    device_id,
    did,
    fault_type,
    message,
    timestamp
) -> None
```

Publishes an alert to RabbitMQ and Supabase.

This method sends an alert message containing fault details to a specified
RabbitMQ queue and also stores the alert data in Supabase for further processing
or record-keeping.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| queue_name | str | The name of the RabbitMQ queue to publish the alert to. | None |
| device_id | str | The unique identifier of the device where the fault occurred. | None |
| did | str | The unique identifier for the detection instance. | None |
| fault_type | str | The type of fault detected (e.g., "temperature_fault"). | None |
| message | str | A descriptive message providing details about the fault. | None |
| timestamp | str | The timestamp when the fault was detected. | None |

**Returns:**

| Type | Description |
|---|---|
| None | None |

??? example "View Source"
            def publish_alert(self,  queue_name, device_id, did, fault_type, message, timestamp) -> None:

                """

                Publishes an alert to RabbitMQ and Supabase.

                This method sends an alert message containing fault details to a specified

                RabbitMQ queue and also stores the alert data in Supabase for further processing

                or record-keeping.

                Args:

                    queue_name (str): The name of the RabbitMQ queue to publish the alert to.

                    device_id (str): The unique identifier of the device where the fault occurred.

                    did (str): The unique identifier for the detection instance.

                    fault_type (str): The type of fault detected (e.g., "temperature_fault").

                    message (str): A descriptive message providing details about the fault.

                    timestamp (str): The timestamp when the fault was detected.

                Returns:

                    None

                """

                alert_data = {

                    'device_id': device_id,

                    'fault_type': fault_type,

                    'status': 'open',

                    'message': message,

                    'detected_at': timestamp,

                    'did': did,

                }

                self.publish_to_rabbitmq(queue_name, alert_data)

                self.publish_to_supabase(alert_data)

    
#### publish_to_rabbitmq

```python3
def publish_to_rabbitmq(
    self,
    queue_name,
    alert_data
) -> None
```

Publishes alert data to a RabbitMQ queue.

This method declares a queue with the specified queue name, binds it to the
alert exchange using the routing key, and publishes the alert data to the queue.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| queue_name | str | The name of the queue to publish the alert data to. | None |
| alert_data | dict | The alert data to be published. It will be serialized to JSON format. | None |

**Raises:**

| Type | Description |
|---|---|
| pika.exceptions.AMQPError | If there is an error during queue declaration, binding, or publishing. |

??? example "View Source"
            def publish_to_rabbitmq(self, queue_name, alert_data) -> None:

                """

                Publishes alert data to a RabbitMQ queue.

                This method declares a queue with the specified queue name, binds it to the

                alert exchange using the routing key, and publishes the alert data to the queue.

                Args:

                    queue_name (str): The name of the queue to publish the alert data to.

                    alert_data (dict): The alert data to be published. It will be serialized to JSON format.

                Raises:

                    pika.exceptions.AMQPError: If there is an error during queue declaration, binding, or publishing.

                """

                routing_key = f'_{queue_name}'

                self.channel.queue_declare(queue=routing_key)

                self.channel.queue_bind(exchange=self.ALERT_EXCHANGE_NAME, queue=routing_key, routing_key=routing_key)

                self.channel.basic_publish(exchange=self.ALERT_EXCHANGE_NAME, routing_key=routing_key, body=json.dumps(alert_data))

    
#### publish_to_supabase

```python3
def publish_to_supabase(
    self,
    alert_data
) -> None
```

Publishes alert data to the Supabase table.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| alert_data | dict | A dictionary containing the alert data to be published. | None |

**Returns:**

| Type | Description |
|---|---|
| None | None |

??? example "View Source"
            def publish_to_supabase(self, alert_data) -> None:

                """

                Publishes alert data to the Supabase table.

                Args:

                    alert_data (dict): A dictionary containing the alert data to be published.

                Returns:

                    None

                """

                try:

                    response = self.supabase.table('fault_status').insert(alert_data).execute()

                except Exception as e:

                    logging.error(f" [!] Error publishing to Supabase: {e}")

                    return

    
#### run_fault_detection

```python3
def run_fault_detection(
    self
) -> None
```

Listens for sensor data messages and performs fault detection.

??? example "View Source"
            def run_fault_detection(self) -> None:

                """

                Listens for sensor data messages and performs fault detection.

                """

                channel = self.connection.channel()

                channel.exchange_declare(exchange=self.EXCHANGE_NAME, exchange_type='topic', durable=True)

                result = channel.queue_declare(queue='', durable=True, exclusive=True)

                queue_name = result.method.queue

                channel.queue_bind(exchange=self.EXCHANGE_NAME, queue=queue_name, routing_key='#')

                logging.info("👾🐇 Waiting for sensor data...")

                def callback(ch, method, properties, body):

                    try:

                        data = json.loads(body.decode())

                        self.detect_faults(data, method.routing_key)

                    except Exception as e:

                        logging.error("[!] Error processing message:", e)

                channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)

                channel.start_consuming()

    
#### setup_realtime_subscription

```python3
def setup_realtime_subscription(
    self
) -> None
```

Sets up a realtime subscription to monitor and handle table changes.

??? example "View Source"
            async def setup_realtime_subscription(self) -> None:

                """

                Sets up a realtime subscription to monitor and handle table changes.

                """

                async_client = await create_async_client(config('SUPABASE_URL'), config('SUPABASE_API_KEY'))

                def handle_change(payload):

                    logging.info("👾 Threshold updated from somewhere else!")

                    if payload['event_type'] in ('INSERT', 'UPDATE'):

                        self.fault_thresholds = self.process_threshold_data(payload['new'])

                    elif payload['event_type'] == 'DELETE':

                        self.fault_thresholds = self.get_default_thresholds()

                channel = await async_client.channel('threshold_changes')\

                    .on_postgres_changes(

                        event='UPDATE',

                        schema='public',

                        table='fault_thresholds',

                        callback=handle_change

                    ).subscribe()

                logging.info("👾[✓] Realtime subscription active for threshold values.", async_client.realtime.is_connected)

                while True:

                    await asyncio.sleep(3600)

### IAQSensorSimulator

```python3
class IAQSensorSimulator(
    
)
```

#### Attributes

| Name | Type | Description | Default |
|---|---|---|---|
| RABBITMQ_URL | str | The RabbitMQ connection URL. | None |
| RABBITMQ_HOST | str | The RabbitMQ host address. | None |
| EXCHANGE_NAME | str | The name of the RabbitMQ exchange. | None |
| interval_seconds | int | The interval in seconds between data generation cycles. | None |
| interval_total_seconds | int | The total elapsed time in seconds for the simulation. | None |
| connection | aio_pika.Connection | The RabbitMQ connection object. | None |
| channel | aio_pika.Channel | The RabbitMQ channel object. | None |
| exchange | aio_pika.Exchange | The RabbitMQ exchange object. | None |
| supabase | supabase.Client | The Supabase client for interacting with the database. | None |

??? example "View Source"
        class IAQSensorSimulator:

            """

            Attributes:

                RABBITMQ_URL (str): The RabbitMQ connection URL.

                RABBITMQ_HOST (str): The RabbitMQ host address.

                EXCHANGE_NAME (str): The name of the RabbitMQ exchange.

                interval_seconds (int): The interval in seconds between data generation cycles.

                interval_total_seconds (int): The total elapsed time in seconds for the simulation.

                connection (aio_pika.Connection): The RabbitMQ connection object.

                channel (aio_pika.Channel): The RabbitMQ channel object.

                exchange (aio_pika.Exchange): The RabbitMQ exchange object.

                supabase (supabase.Client): The Supabase client for interacting with the database.

            Methods:

                __init__():

                    Initializes the IAQSensorSimulator with RabbitMQ and Supabase configurations.

                init_rabbitmq():

                    Asynchronously initializes the RabbitMQ connection, channel, and exchange.

                close_rabbitmq():

                    Asynchronously closes the RabbitMQ connection and channel.

                get_devices_from_supabase():

                    Fetches the list of devices from the Supabase database.

                generate_iaq_data(device_id):

                    Generates basic IAQ data (temperature, humidity, CO2) for a given device.

                generate_iaq_data_advanced(device_id, did, sensor_type, ...):

                    Generates advanced IAQ data with sinusoidal patterns, noise, and spikes.

                generate_occupancy_data_advanced(device_id, did, sensor_type):

                    Generates advanced occupancy data, including online status, sensitivity, and occupancy status.

                generate_power_data_advanced(device_id, did, sensor_type):

                    Generates advanced power consumption data with base levels, noise, and spikes.

                generate_iot_data(device_id, did, sensor_type):

                    Generates IoT data for a specific sensor type (e.g., temperature, humidity, power meter).

                publish_to_rabbitmq(data_list):

                    Publishes a list of sensor data to RabbitMQ with appropriate routing keys.

                publish_batch(json_list):

                    Asynchronously publishes a batch of sensor data to RabbitMQ.

                publish_to_supabase(data_list):

                    Publishes a list of sensor data to the Supabase database.

                run_simulation():

                    Runs the IAQ sensor simulation, generating and publishing data at regular intervals.

            """

            def __init__(self):

                """

                Initializes the simulation agent with RabbitMQ and Supabase configurations.

                """

                # RabbitMQ connection parameters

                self.RABBITMQ_URL = 'amqp://guest:guest@localhost:5672/' if config('ENVIRONMENT', default='local') == 'local' else config('RABBITMQ_URL')

                self.RABBITMQ_HOST = 'localhost' if config('ENVIRONMENT', default='local') == 'local' else config('RABBITMQ_HOST')

                self.EXCHANGE_NAME = config('EXCHANGE_NAME', default='hotel_iot')

                self.interval_seconds = 5

                self.interval_total_seconds = self.interval_seconds

                # RabbitMQ setup

                self.connection = None

                self.channel = None

                self.exchange = None

                # Supabase setup

                # Initialize Supabase client

                SUPABASE_URL = config('SUPABASE_URL')

                SUPABASE_API_KEY = config('SUPABASE_API_KEY')

                self.supabase = create_client(SUPABASE_URL, SUPABASE_API_KEY)

            async def init_rabbitmq(self) -> None:

                """

                Initialize a connection to RabbitMQ using a robust connection and set up

                a communication channel with a durable topic exchange.

                This method establishes a robust connection to the RabbitMQ server using

                the provided RabbitMQ URL, creates a communication channel, and declares

                a durable topic exchange with the specified exchange name.

                """

                self.connection = await connect_robust(self.RABBITMQ_URL)

                self.channel = await self.connection.channel()

                self.exchange = await self.channel.declare_exchange(

                                    name=self.EXCHANGE_NAME,

                                    type='topic',

                                    durable=True

                                )

            async def close_rabbitmq(self) -> None:

                """

                Asynchronously closes the RabbitMQ channel and connection.

                This method ensures that both the channel and connection to RabbitMQ

                are properly closed if they exist. It first closes the channel, followed

                by the connection, to release resources and clean up.

                Raises:

                    Any exceptions raised during the closing of the channel or connection.

                """

                if self.channel:

                    await self.channel.close()

                if self.connection:

                    await self.connection.close()

            def get_devices_from_supabase(self) -> list:

                """

                Fetches a list of devices from the Supabase database.

                This method queries the 'devices' table in the Supabase database and retrieves

                all records. If devices are found, they are returned as a list. If no devices

                are found, an empty list is returned, and a message is printed to indicate this.

                Returns:

                    list: A list of device records if found, otherwise an empty list.

                """

                # Fetch devices from Supabase

                devices = self.supabase.table('devices').select('*').execute()

                if devices.data:

                    return devices.data

                else:

                    logging.info("No devices found in Supabase.")

                    return []

            def generate_iaq_data_advanced(self, device_id, did, sensor_type,

                                           start_time_str="2024-12-27 00:00:00",

                                           temperature_base=27,

                                           temperature_amplitude=0.5,

                                           humidity_base=50,

                                           humidity_amplitude=0.5,

                                           co2_base=500,

                                           co2_spike_chance=0.01,

                                           co2_spike_magnitude_range=(300, 800),

                                           temperature_noise_std=0.05,

                                           humidity_noise_std=1.5,

                                           co2_noise_std=20) -> tuple:

                """

                Generate advanced Indoor Air Quality (IAQ) data including temperature, humidity, and CO2 levels.

                This method simulates IAQ data using sinusoidal patterns, diurnal adjustments, random noise, 

                and occasional CO2 spikes to mimic real-world environmental variations.

                Args:

                    device_id (str): The unique identifier for the device generating the data.

                    did (str): Device ID or additional identifier for the data source.

                    sensor_type (str): The type of sensor generating the data.

                    start_time_str (str, optional): The starting timestamp for the simulation in the format 

                        "YYYY-MM-DD HH:MM:SS". Defaults to "2024-12-27 00:00:00".

                    temperature_base (float, optional): The base temperature value in degrees Celsius. Defaults to 27.

                    temperature_amplitude (float, optional): The amplitude of the sinusoidal temperature variation. Defaults to 0.5.

                    humidity_base (float, optional): The base humidity value in percentage. Defaults to 50.

                    humidity_amplitude (float, optional): The amplitude of the sinusoidal humidity variation. Defaults to 0.5.

                    co2_base (int, optional): The base CO2 level in ppm. Defaults to 500.

                    co2_spike_chance (float, optional): The probability of a CO2 spike occurring at each time step. Defaults to 0.01.

                    co2_spike_magnitude_range (tuple, optional): The range of CO2 spike magnitudes in ppm. Defaults to (300, 800).

                    temperature_noise_std (float, optional): The standard deviation of random noise added to temperature. Defaults to 0.05.

                    humidity_noise_std (float, optional): The standard deviation of random noise added to humidity. Defaults to 1.5.

                    co2_noise_std (float, optional): The standard deviation of random noise added to CO2 levels. Defaults to 20.

                Returns:

                    tuple: A tuple containing:

                        - temperature (float): The simulated temperature value in degrees Celsius.

                        - humidity (float): The simulated humidity value in percentage.

                        - co2 (float): The simulated CO2 level in ppm.

                """

                start_time = datetime.strptime(start_time_str, "%Y-%m-%d %H:%M:%S")

                current_time = start_time + self.interval_total_seconds * timedelta(seconds=1)

                t_sec = current_time.second

                co2_spike_value = 0

                co2_spike_decay = 0

                # Temperature: base + sinusoidal pattern with a 24-hour cycle + noise

                temperature = temperature_base + temperature_amplitude * math.sin(2 * math.pi * t_sec / 86400 - math.pi / 2)

                hour_of_day = current_time.hour + current_time.minute / 60

                diurnal_adjustment = -5 * math.cos(2 * math.pi * hour_of_day / 24)

                temperature += diurnal_adjustment

                temperature += random.gauss(0, temperature_noise_std)

                # Humidity inverse of temperature with sinusoidal pattern + noise

                humidity = humidity_base - humidity_amplitude * math.sin(2 * math.pi * t_sec / 86400 - math.pi / 2)

                humidity += random.gauss(0, humidity_noise_std)

                humidity = max(30, min(70, humidity))

                # CO2 base level and spikes

                co2_base = max(400, min(1200, co2_base))

                if co2_spike_value > 0:

                    co2_spike_value *= co2_spike_decay

                elif random.random() < co2_spike_chance:

                    co2_spike_value = random.randint(*co2_spike_magnitude_range)

                    co2_spike_decay = random.uniform(0.95, 0.99)

                co2 = co2_base + co2_spike_value + random.gauss(0, co2_noise_std)

                return temperature, humidity, co2

            def generate_occupancy_data_advanced(self, device_id, did, sensor_type) -> tuple:

                """

                Generates advanced occupancy data for a given device.

                This method simulates the occupancy status, online status, and sensitivity 

                of a device based on the current time and random chance. It also introduces 

                a small probability of anomalies in the generated data.

                Args:

                    device_id (str): The unique identifier of the device.

                    did (str): The device ID used for internal processing.

                    sensor_type (str): The type of sensor associated with the device.

                Returns:

                    tuple: A tuple containing:

                        - online_status (str): The online status of the device, either 'online' or 'offline'.

                        - sensitivity (str): The sensitivity level of the device, represented as a percentage 

                            ('0%', '25%', '50%', '75%', or '100%').

                        - occupancy_status (str): The occupancy status of the device, either 'occupied' or 'unoccupied'.

                """

                current_time = datetime.strptime("2024-12-27 00:00:00", "%Y-%m-%d %H:%M:%S")

                current_time = current_time + self.interval_total_seconds * timedelta(seconds=1)

                if 0 <= current_time.hour < 6 or 12 <= current_time.hour < 18:

                    occupancy_status = 'unoccupied'

                    occupancy_chance = random.random()

                    if occupancy_chance < 0.02:

                        occupancy_status = 'occupied'

                else:

                    occupancy_status = 'occupied'

                online_chance = random.random()

                if online_chance < 0.02:

                    online_status = 'offline'

                else:

                    online_status = 'online'

                if online_status == 'offline':

                    sensitivity = '0%'

                elif random.random() > 0.02:

                    sensitivity = '100%'

                else:

                    sensitivity = random.choice(['0%', '25%', '50%', '75%'])

                return online_status, sensitivity, occupancy_status

            def generate_power_data_advanced(self, device_id, did, sensor_type) -> float:

                """

                Generates simulated power consumption data for a device with advanced features 

                such as random noise, base power, and occasional power spikes.

                Args:

                    device_id (str): The unique identifier for the device.

                    did (str): Additional identifier for the device (not used in the current implementation).

                    sensor_type (str): The type of sensor associated with the device (not used in the current implementation).

                Returns:

                    float: Simulated power consumption value in kilowatts (kW).

                Notes:

                    - The base power consumption is randomly generated within a range of 0.1 to 2.5 kW.

                    - Power spikes occur with a 10% probability and have a magnitude between 3 and 10 kW.

                    - Power spikes decay over time with a random decay factor between 0.95 and 0.99.

                    - Random Gaussian noise with a standard deviation of 0.1 kW is added to the final power value.

                """

                power_spike_magnitude_range = (3, 10)  # kW

                power_base = random.uniform(0.1, 2.5)  # kW

                power_noise_std = 0.1  # kW

                power_spike_chance = random.random()

                power_spike_decay = random.uniform(0.95, 0.99)

                power_spike_value = 0

                if power_spike_value > 0:

                    power_spike_value *= power_spike_decay

                elif power_spike_chance < 0.1:  # 10% chance of a spike

                    power_spike_value = random.randint(*power_spike_magnitude_range)

                    power_spike_decay = random.uniform(0.95, 0.99)

                power_meter = power_base + power_spike_value + random.gauss(0, power_noise_std)

                return power_meter

            def generate_iot_data(self, device_id, did, sensor_type) -> dict:

                """

                Generates IoT data for a given device based on the specified sensor type.

                Args:

                    device_id (str): The unique identifier of the IoT device.

                    did (str): The unique identifier for the data entry.

                    sensor_type (str): The type of sensor data to generate. 

                        Supported values are:

                        - 'power_meter': Generates power meter data.

                        - 'temperature': Generates temperature data.

                        - 'humidity': Generates humidity data.

                        - 'co2': Generates CO2 data.

                        - 'online_status': Generates online status data.

                        - 'occupancy_status': Generates occupancy status data.

                        - 'sensitivity': Generates sensitivity data.

                Returns:

                    dict: A dictionary containing the generated IoT data with the following keys:

                        - "datetime" (str): The ISO 8601 formatted timestamp of the data.

                        - "id" (str): The unique identifier for the data entry.

                        - "device_id" (str): The unique identifier of the IoT device.

                        - "<sensor_type>" (varies): The generated value for the specified sensor type.

                        - "sensor_type" (str): The type of sensor data generated.

                Notes:

                    - The method uses helper functions to generate specific types of data:

                      `generate_iaq_data_advanced`, `generate_occupancy_data_advanced`, and 

                      `generate_power_data_advanced`.

                    - The `locals()` function is used to dynamically access the generated 

                      sensor data based on the `sensor_type`.

                """

                current_time = datetime.strptime("2024-12-27 00:00:00", "%Y-%m-%d %H:%M:%S")

                current_time = current_time + self.interval_total_seconds * timedelta(seconds=1)

                # NOTE: These variables are used in locals() to access the generated data

                temperature, humidity, co2 = self.generate_iaq_data_advanced(device_id, did, sensor_type)

                online_status, sensitivity, occupancy_status = self.generate_occupancy_data_advanced(device_id, did, sensor_type)

                power_meter = self.generate_power_data_advanced(device_id, did, sensor_type)

                if sensor_type == 'power_meter':

                    return {

                        "datetime": current_time.isoformat(),

                        'id': did,

                        "device_id": device_id,

                        "power_meter": round(power_meter, 2),

                        "sensor_type": sensor_type

                    }

                elif sensor_type in ['temperature', 'humidity', 'co2']:

                    return {

                        "datetime": current_time.isoformat(),

                        "id": did,

                        "device_id": device_id,

                        sensor_type: round(locals()[sensor_type], 2),

                        "sensor_type": sensor_type

                    }

                elif sensor_type in ['online_status', 'occupancy_status', 'sensitivity']:

                    return {

                        "datetime": current_time.isoformat(),

                        "id": did,

                        "device_id": device_id,

                        sensor_type: locals()[sensor_type],

                        "sensor_type": sensor_type

                    }

            def publish_to_rabbitmq(self, data_list) -> None:

                """

                Publishes a list of data to RabbitMQ with dynamically generated routing keys.

                This method processes a list of data dictionaries, determines the appropriate

                routing key for each data item based on its `sensor_type` and `device_id`, and

                publishes the data to a RabbitMQ exchange.

                Args:

                    data_list (list): A list of dictionaries, where each dictionary represents

                        a data item to be published. Each dictionary must contain the following keys:

                        - 'device_id' (str): The unique identifier of the device, formatted as a

                          string with parts separated by hyphens.

                        - 'sensor_type' (str): The type of sensor (e.g., 'temperature', 'humidity',

                          'power_meter_...', etc.).

                Routing Key Generation:

                    - For sensor types starting with 'power_meter_', the routing key suffix is "POW".

                    - For other sensor types, the suffix is determined by the `routing_key_map`.

                    - If the sensor type is not found in the `routing_key_map`, the suffix defaults

                      to "UNKNOWN".

                    - The final routing key is constructed by combining the first three parts of

                      the `device_id` with the suffix, separated by hyphens.

                RabbitMQ Operations:

                    - Declares a queue with the generated routing key.

                    - Binds the queue to the specified exchange using the routing key.

                    - Publishes the data to the exchange with the routing key.

                Raises:

                    KeyError: If a required key ('device_id' or 'sensor_type') is missing from a

                        data dictionary in the `data_list`.

                    Exception: If there is an issue with RabbitMQ operations (e.g., queue declaration,

                        binding, or publishing).

                Note:

                    This method assumes that `self.channel` is a valid RabbitMQ channel and

                    `self.EXCHANGE_NAME` is the name of the RabbitMQ exchange to publish to.

                """

                routing_key_map = {

                    'temperature': 'IAQ',

                    'humidity': 'IAQ',

                    'co2': 'IAQ',

                    'online_status': 'OCC',

                    'occupancy_status': 'OCC',

                    'sensitivity': 'OCC'

                }

                for data in data_list:

                    device_id_parts = data['device_id'].split('-')

                    sensor_type = data['sensor_type']

                    if sensor_type.startswith('power_meter_'):

                        routing_key_suffix = "POW"

                    else:

                        routing_key_suffix = routing_key_map.get(sensor_type, "UNKNOWN")

                    routing_key = '-'.join(device_id_parts[:3]) + f"-{routing_key_suffix}"

                    self.channel.queue_declare(queue=routing_key)

                    self.channel.queue_bind(exchange=self.EXCHANGE_NAME, queue=routing_key, routing_key=routing_key)

                    self.channel.basic_publish(exchange=self.EXCHANGE_NAME, routing_key=routing_key, body=json.dumps(data))

            async def publish_batch(self, json_list) -> None:

                """

                Publishes a batch of JSON messages to RabbitMQ queues based on sensor types.

                This asynchronous method connects to a RabbitMQ server, declares queues dynamically

                based on the `sensor_type` field in each message, binds the queues to an exchange,

                and publishes the messages to the appropriate queues.

                Args:

                    json_list (list): A list of dictionaries, where each dictionary represents a 

                                      JSON message containing a `sensor_type` key and other data.

                Raises:

                    Exception: If there is an issue with connecting to RabbitMQ, declaring queues,

                               or publishing messages.

                Notes:

                    - The RabbitMQ connection URL is retrieved from the `RABBITMQ_URL` environment variable.

                    - The queues are declared as durable, ensuring they persist even if RabbitMQ restarts.

                    - The messages are published with a delivery mode of 2, making them persistent.

                    - The method uses asyncio to handle multiple tasks concurrently.

                """

                connection = await connect_robust(config('RABBITMQ_URL'))

                channel = await connection.channel()

                tasks = []

                for msg in json_list:

                    sensor_type = msg['sensor_type']

                    queue_name = f"{sensor_type}_queue"

                    await channel.declare_queue(queue_name, durable=True)

                    queue = await channel.declare_queue(queue_name, durable=True)

                    await queue.bind(self.EXCHANGE_NAME, routing_key=queue_name)

                    tasks.append(

                        self.exchange.publish(

                            Message(body=json.dumps(msg).encode(), delivery_mode=2),

                            routing_key=queue_name

                        )

                    )

                await asyncio.gather(*tasks)

                await connection.close()

            def publish_to_supabase(self, data_list) -> None:

                """

                Publishes a list of sensor data to a Supabase table.

                This method transforms the input data into the required format and uploads it

                to the 'sensor_data_latest' table in Supabase. The transformation includes

                mapping the input data to a dictionary with specific keys and converting the

                timestamp to a Unix timestamp.

                Args:

                    data_list (list): A list of dictionaries, where each dictionary contains

                        the following keys:

                        - 'device_id' (str): The unique identifier of the device.

                        - 'sensor_type' (str): The type of sensor (e.g., temperature, humidity).

                        - 'datetime' (str): The ISO 8601 formatted datetime string.

                        - 'id' (int): The unique identifier for the data point.

                        - A key matching the value of 'sensor_type' (e.g., 'temperature'): The

                          sensor reading value.

                Raises:

                    ValueError: If the 'datetime' field in the input data cannot be parsed

                        into a valid datetime object.

                Notes:

                    - The 'timestamp' field is derived from the 'datetime' field and is stored

                      as a Unix timestamp.

                    - The 'did' field is derived from the 'id' field and is stored as an integer.

                    - The 'upsert' operation ensures that existing records with the same

                      'device_id' and 'datapoint' are updated, while new records are inserted.

                """

                # transform data_list to a list of dictionaries with the required keys to match the Supabase table

                data_list = list(map(lambda x: {

                    'device_id': x['device_id'],

                    'datapoint': x['sensor_type'],

                    'value': x[x['sensor_type']],

                    'timestamp': int(datetime.fromisoformat(x['datetime']).timestamp()),

                    'datetime': x['datetime'],

                    'did': int(x['id'])}, data_list))

                self.supabase.table('sensor_data_latest').upsert(data_list, on_conflict='device_id, datapoint').execute()

            async def run_simulation(self) -> None:

                """

                Runs the IAQ (Indoor Air Quality) Sensor Simulator.

                This asynchronous method initializes RabbitMQ, retrieves devices from Supabase, 

                generates IoT data for each device, and publishes the data to both Supabase 

                and RabbitMQ in batches. The simulation runs for a specified number of entries 

                or until interrupted.

                """

                logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

                logging.info("🤖 IAQ Sensor Simulator started.")

                logging.info("🤖 RabbitMQ dashboard available at: http://localhost:15672")

                get_devices = self.get_devices_from_supabase()

                await self.init_rabbitmq()

                try:

                    max_entries = config('MAX_ENTRIES', default=1000, cast=int)

                    for _ in range(max_entries):

                        iaq_data_list = list(map(

                            lambda d: self.generate_iot_data(d['device_identifier'], d['id'], d['sensor_type']),

                            get_devices

                        ))

                        iaq_data_list = list(filter(None, iaq_data_list))

                        self.publish_to_supabase(iaq_data_list)

                        await self.publish_batch(iaq_data_list)

                        self.interval_total_seconds += self.interval_seconds

                        await asyncio.sleep(self.interval_seconds)

                except KeyboardInterrupt:

                    logging.info("IAQ Sensor Simulator stopped.")

                except Exception as e:

                    logging.error(f"Simulation error: {e}")

                finally:

                    await self.close_rabbitmq()

                    logging.info("Cleanup done. Bye!")

------

#### Methods

    
#### close_rabbitmq

```python3
def close_rabbitmq(
    self
) -> None
```

Asynchronously closes the RabbitMQ channel and connection.

This method ensures that both the channel and connection to RabbitMQ
are properly closed if they exist. It first closes the channel, followed
by the connection, to release resources and clean up.

Raises:
    Any exceptions raised during the closing of the channel or connection.

??? example "View Source"
            async def close_rabbitmq(self) -> None:

                """

                Asynchronously closes the RabbitMQ channel and connection.

                This method ensures that both the channel and connection to RabbitMQ

                are properly closed if they exist. It first closes the channel, followed

                by the connection, to release resources and clean up.

                Raises:

                    Any exceptions raised during the closing of the channel or connection.

                """

                if self.channel:

                    await self.channel.close()

                if self.connection:

                    await self.connection.close()

    
#### generate_iaq_data_advanced

```python3
def generate_iaq_data_advanced(
    self,
    device_id,
    did,
    sensor_type,
    start_time_str='2024-12-27 00:00:00',
    temperature_base=27,
    temperature_amplitude=0.5,
    humidity_base=50,
    humidity_amplitude=0.5,
    co2_base=500,
    co2_spike_chance=0.01,
    co2_spike_magnitude_range=(300, 800),
    temperature_noise_std=0.05,
    humidity_noise_std=1.5,
    co2_noise_std=20
) -> tuple
```

Generate advanced Indoor Air Quality (IAQ) data including temperature, humidity, and CO2 levels.

This method simulates IAQ data using sinusoidal patterns, diurnal adjustments, random noise, 
and occasional CO2 spikes to mimic real-world environmental variations.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| device_id | str | The unique identifier for the device generating the data. | None |
| did | str | Device ID or additional identifier for the data source. | None |
| sensor_type | str | The type of sensor generating the data. | None |
| start_time_str | str | The starting timestamp for the simulation in the format <br>"YYYY-MM-DD HH:MM:SS". Defaults to "2024-12-27 00:00:00". | None |
| temperature_base | float | The base temperature value in degrees Celsius. Defaults to 27. | 27 |
| temperature_amplitude | float | The amplitude of the sinusoidal temperature variation. Defaults to 0.5. | 0.5 |
| humidity_base | float | The base humidity value in percentage. Defaults to 50. | 50 |
| humidity_amplitude | float | The amplitude of the sinusoidal humidity variation. Defaults to 0.5. | 0.5 |
| co2_base | int | The base CO2 level in ppm. Defaults to 500. | 500 |
| co2_spike_chance | float | The probability of a CO2 spike occurring at each time step. Defaults to 0.01. | 0.01 |
| co2_spike_magnitude_range | tuple | The range of CO2 spike magnitudes in ppm. Defaults to (300, 800). | (300, 800) |
| temperature_noise_std | float | The standard deviation of random noise added to temperature. Defaults to 0.05. | 0.05 |
| humidity_noise_std | float | The standard deviation of random noise added to humidity. Defaults to 1.5. | 1.5 |
| co2_noise_std | float | The standard deviation of random noise added to CO2 levels. Defaults to 20. | 20 |

**Returns:**

| Type | Description |
|---|---|
| tuple | A tuple containing:<br>- temperature (float): The simulated temperature value in degrees Celsius.<br>- humidity (float): The simulated humidity value in percentage.<br>- co2 (float): The simulated CO2 level in ppm. |

??? example "View Source"
            def generate_iaq_data_advanced(self, device_id, did, sensor_type,

                                           start_time_str="2024-12-27 00:00:00",

                                           temperature_base=27,

                                           temperature_amplitude=0.5,

                                           humidity_base=50,

                                           humidity_amplitude=0.5,

                                           co2_base=500,

                                           co2_spike_chance=0.01,

                                           co2_spike_magnitude_range=(300, 800),

                                           temperature_noise_std=0.05,

                                           humidity_noise_std=1.5,

                                           co2_noise_std=20) -> tuple:

                """

                Generate advanced Indoor Air Quality (IAQ) data including temperature, humidity, and CO2 levels.

                This method simulates IAQ data using sinusoidal patterns, diurnal adjustments, random noise, 

                and occasional CO2 spikes to mimic real-world environmental variations.

                Args:

                    device_id (str): The unique identifier for the device generating the data.

                    did (str): Device ID or additional identifier for the data source.

                    sensor_type (str): The type of sensor generating the data.

                    start_time_str (str, optional): The starting timestamp for the simulation in the format 

                        "YYYY-MM-DD HH:MM:SS". Defaults to "2024-12-27 00:00:00".

                    temperature_base (float, optional): The base temperature value in degrees Celsius. Defaults to 27.

                    temperature_amplitude (float, optional): The amplitude of the sinusoidal temperature variation. Defaults to 0.5.

                    humidity_base (float, optional): The base humidity value in percentage. Defaults to 50.

                    humidity_amplitude (float, optional): The amplitude of the sinusoidal humidity variation. Defaults to 0.5.

                    co2_base (int, optional): The base CO2 level in ppm. Defaults to 500.

                    co2_spike_chance (float, optional): The probability of a CO2 spike occurring at each time step. Defaults to 0.01.

                    co2_spike_magnitude_range (tuple, optional): The range of CO2 spike magnitudes in ppm. Defaults to (300, 800).

                    temperature_noise_std (float, optional): The standard deviation of random noise added to temperature. Defaults to 0.05.

                    humidity_noise_std (float, optional): The standard deviation of random noise added to humidity. Defaults to 1.5.

                    co2_noise_std (float, optional): The standard deviation of random noise added to CO2 levels. Defaults to 20.

                Returns:

                    tuple: A tuple containing:

                        - temperature (float): The simulated temperature value in degrees Celsius.

                        - humidity (float): The simulated humidity value in percentage.

                        - co2 (float): The simulated CO2 level in ppm.

                """

                start_time = datetime.strptime(start_time_str, "%Y-%m-%d %H:%M:%S")

                current_time = start_time + self.interval_total_seconds * timedelta(seconds=1)

                t_sec = current_time.second

                co2_spike_value = 0

                co2_spike_decay = 0

                # Temperature: base + sinusoidal pattern with a 24-hour cycle + noise

                temperature = temperature_base + temperature_amplitude * math.sin(2 * math.pi * t_sec / 86400 - math.pi / 2)

                hour_of_day = current_time.hour + current_time.minute / 60

                diurnal_adjustment = -5 * math.cos(2 * math.pi * hour_of_day / 24)

                temperature += diurnal_adjustment

                temperature += random.gauss(0, temperature_noise_std)

                # Humidity inverse of temperature with sinusoidal pattern + noise

                humidity = humidity_base - humidity_amplitude * math.sin(2 * math.pi * t_sec / 86400 - math.pi / 2)

                humidity += random.gauss(0, humidity_noise_std)

                humidity = max(30, min(70, humidity))

                # CO2 base level and spikes

                co2_base = max(400, min(1200, co2_base))

                if co2_spike_value > 0:

                    co2_spike_value *= co2_spike_decay

                elif random.random() < co2_spike_chance:

                    co2_spike_value = random.randint(*co2_spike_magnitude_range)

                    co2_spike_decay = random.uniform(0.95, 0.99)

                co2 = co2_base + co2_spike_value + random.gauss(0, co2_noise_std)

                return temperature, humidity, co2

    
#### generate_iot_data

```python3
def generate_iot_data(
    self,
    device_id,
    did,
    sensor_type
) -> dict
```

Generates IoT data for a given device based on the specified sensor type.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| device_id | str | The unique identifier of the IoT device. | None |
| did | str | The unique identifier for the data entry. | None |
| sensor_type | str | The type of sensor data to generate. <br>Supported values are:<br>- 'power_meter': Generates power meter data.<br>- 'temperature': Generates temperature data.<br>- 'humidity': Generates humidity data.<br>- 'co2': Generates CO2 data.<br>- 'online_status': Generates online status data.<br>- 'occupancy_status': Generates occupancy status data.<br>- 'sensitivity': Generates sensitivity data. | None |

**Returns:**

| Type | Description |
|---|---|
| dict | A dictionary containing the generated IoT data with the following keys:<br>- "datetime" (str): The ISO 8601 formatted timestamp of the data.<br>- "id" (str): The unique identifier for the data entry.<br>- "device_id" (str): The unique identifier of the IoT device.<br>- "<sensor_type>" (varies): The generated value for the specified sensor type.<br>- "sensor_type" (str): The type of sensor data generated. |

??? example "View Source"
            def generate_iot_data(self, device_id, did, sensor_type) -> dict:

                """

                Generates IoT data for a given device based on the specified sensor type.

                Args:

                    device_id (str): The unique identifier of the IoT device.

                    did (str): The unique identifier for the data entry.

                    sensor_type (str): The type of sensor data to generate. 

                        Supported values are:

                        - 'power_meter': Generates power meter data.

                        - 'temperature': Generates temperature data.

                        - 'humidity': Generates humidity data.

                        - 'co2': Generates CO2 data.

                        - 'online_status': Generates online status data.

                        - 'occupancy_status': Generates occupancy status data.

                        - 'sensitivity': Generates sensitivity data.

                Returns:

                    dict: A dictionary containing the generated IoT data with the following keys:

                        - "datetime" (str): The ISO 8601 formatted timestamp of the data.

                        - "id" (str): The unique identifier for the data entry.

                        - "device_id" (str): The unique identifier of the IoT device.

                        - "<sensor_type>" (varies): The generated value for the specified sensor type.

                        - "sensor_type" (str): The type of sensor data generated.

                Notes:

                    - The method uses helper functions to generate specific types of data:

                      `generate_iaq_data_advanced`, `generate_occupancy_data_advanced`, and 

                      `generate_power_data_advanced`.

                    - The `locals()` function is used to dynamically access the generated 

                      sensor data based on the `sensor_type`.

                """

                current_time = datetime.strptime("2024-12-27 00:00:00", "%Y-%m-%d %H:%M:%S")

                current_time = current_time + self.interval_total_seconds * timedelta(seconds=1)

                # NOTE: These variables are used in locals() to access the generated data

                temperature, humidity, co2 = self.generate_iaq_data_advanced(device_id, did, sensor_type)

                online_status, sensitivity, occupancy_status = self.generate_occupancy_data_advanced(device_id, did, sensor_type)

                power_meter = self.generate_power_data_advanced(device_id, did, sensor_type)

                if sensor_type == 'power_meter':

                    return {

                        "datetime": current_time.isoformat(),

                        'id': did,

                        "device_id": device_id,

                        "power_meter": round(power_meter, 2),

                        "sensor_type": sensor_type

                    }

                elif sensor_type in ['temperature', 'humidity', 'co2']:

                    return {

                        "datetime": current_time.isoformat(),

                        "id": did,

                        "device_id": device_id,

                        sensor_type: round(locals()[sensor_type], 2),

                        "sensor_type": sensor_type

                    }

                elif sensor_type in ['online_status', 'occupancy_status', 'sensitivity']:

                    return {

                        "datetime": current_time.isoformat(),

                        "id": did,

                        "device_id": device_id,

                        sensor_type: locals()[sensor_type],

                        "sensor_type": sensor_type

                    }

    
#### generate_occupancy_data_advanced

```python3
def generate_occupancy_data_advanced(
    self,
    device_id,
    did,
    sensor_type
) -> tuple
```

Generates advanced occupancy data for a given device.

This method simulates the occupancy status, online status, and sensitivity 
of a device based on the current time and random chance. It also introduces 
a small probability of anomalies in the generated data.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| device_id | str | The unique identifier of the device. | None |
| did | str | The device ID used for internal processing. | None |
| sensor_type | str | The type of sensor associated with the device. | None |

**Returns:**

| Type | Description |
|---|---|
| tuple | A tuple containing:<br>- online_status (str): The online status of the device, either 'online' or 'offline'.<br>- sensitivity (str): The sensitivity level of the device, represented as a percentage <br>    ('0%', '25%', '50%', '75%', or '100%').<br>- occupancy_status (str): The occupancy status of the device, either 'occupied' or 'unoccupied'. |

??? example "View Source"
            def generate_occupancy_data_advanced(self, device_id, did, sensor_type) -> tuple:

                """

                Generates advanced occupancy data for a given device.

                This method simulates the occupancy status, online status, and sensitivity 

                of a device based on the current time and random chance. It also introduces 

                a small probability of anomalies in the generated data.

                Args:

                    device_id (str): The unique identifier of the device.

                    did (str): The device ID used for internal processing.

                    sensor_type (str): The type of sensor associated with the device.

                Returns:

                    tuple: A tuple containing:

                        - online_status (str): The online status of the device, either 'online' or 'offline'.

                        - sensitivity (str): The sensitivity level of the device, represented as a percentage 

                            ('0%', '25%', '50%', '75%', or '100%').

                        - occupancy_status (str): The occupancy status of the device, either 'occupied' or 'unoccupied'.

                """

                current_time = datetime.strptime("2024-12-27 00:00:00", "%Y-%m-%d %H:%M:%S")

                current_time = current_time + self.interval_total_seconds * timedelta(seconds=1)

                if 0 <= current_time.hour < 6 or 12 <= current_time.hour < 18:

                    occupancy_status = 'unoccupied'

                    occupancy_chance = random.random()

                    if occupancy_chance < 0.02:

                        occupancy_status = 'occupied'

                else:

                    occupancy_status = 'occupied'

                online_chance = random.random()

                if online_chance < 0.02:

                    online_status = 'offline'

                else:

                    online_status = 'online'

                if online_status == 'offline':

                    sensitivity = '0%'

                elif random.random() > 0.02:

                    sensitivity = '100%'

                else:

                    sensitivity = random.choice(['0%', '25%', '50%', '75%'])

                return online_status, sensitivity, occupancy_status

    
#### generate_power_data_advanced

```python3
def generate_power_data_advanced(
    self,
    device_id,
    did,
    sensor_type
) -> float
```

Generates simulated power consumption data for a device with advanced features 

such as random noise, base power, and occasional power spikes.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| device_id | str | The unique identifier for the device. | None |
| did | str | Additional identifier for the device (not used in the current implementation). | None |
| sensor_type | str | The type of sensor associated with the device (not used in the current implementation). | None |

**Returns:**

| Type | Description |
|---|---|
| float | Simulated power consumption value in kilowatts (kW). |

??? example "View Source"
            def generate_power_data_advanced(self, device_id, did, sensor_type) -> float:

                """

                Generates simulated power consumption data for a device with advanced features 

                such as random noise, base power, and occasional power spikes.

                Args:

                    device_id (str): The unique identifier for the device.

                    did (str): Additional identifier for the device (not used in the current implementation).

                    sensor_type (str): The type of sensor associated with the device (not used in the current implementation).

                Returns:

                    float: Simulated power consumption value in kilowatts (kW).

                Notes:

                    - The base power consumption is randomly generated within a range of 0.1 to 2.5 kW.

                    - Power spikes occur with a 10% probability and have a magnitude between 3 and 10 kW.

                    - Power spikes decay over time with a random decay factor between 0.95 and 0.99.

                    - Random Gaussian noise with a standard deviation of 0.1 kW is added to the final power value.

                """

                power_spike_magnitude_range = (3, 10)  # kW

                power_base = random.uniform(0.1, 2.5)  # kW

                power_noise_std = 0.1  # kW

                power_spike_chance = random.random()

                power_spike_decay = random.uniform(0.95, 0.99)

                power_spike_value = 0

                if power_spike_value > 0:

                    power_spike_value *= power_spike_decay

                elif power_spike_chance < 0.1:  # 10% chance of a spike

                    power_spike_value = random.randint(*power_spike_magnitude_range)

                    power_spike_decay = random.uniform(0.95, 0.99)

                power_meter = power_base + power_spike_value + random.gauss(0, power_noise_std)

                return power_meter

    
#### get_devices_from_supabase

```python3
def get_devices_from_supabase(
    self
) -> list
```

Fetches a list of devices from the Supabase database.

This method queries the 'devices' table in the Supabase database and retrieves
all records. If devices are found, they are returned as a list. If no devices
are found, an empty list is returned, and a message is printed to indicate this.

**Returns:**

| Type | Description |
|---|---|
| list | A list of device records if found, otherwise an empty list. |

??? example "View Source"
            def get_devices_from_supabase(self) -> list:

                """

                Fetches a list of devices from the Supabase database.

                This method queries the 'devices' table in the Supabase database and retrieves

                all records. If devices are found, they are returned as a list. If no devices

                are found, an empty list is returned, and a message is printed to indicate this.

                Returns:

                    list: A list of device records if found, otherwise an empty list.

                """

                # Fetch devices from Supabase

                devices = self.supabase.table('devices').select('*').execute()

                if devices.data:

                    return devices.data

                else:

                    logging.info("No devices found in Supabase.")

                    return []

    
#### init_rabbitmq

```python3
def init_rabbitmq(
    self
) -> None
```

Initialize a connection to RabbitMQ using a robust connection and set up

a communication channel with a durable topic exchange.

This method establishes a robust connection to the RabbitMQ server using
the provided RabbitMQ URL, creates a communication channel, and declares
a durable topic exchange with the specified exchange name.

??? example "View Source"
            async def init_rabbitmq(self) -> None:

                """

                Initialize a connection to RabbitMQ using a robust connection and set up

                a communication channel with a durable topic exchange.

                This method establishes a robust connection to the RabbitMQ server using

                the provided RabbitMQ URL, creates a communication channel, and declares

                a durable topic exchange with the specified exchange name.

                """

                self.connection = await connect_robust(self.RABBITMQ_URL)

                self.channel = await self.connection.channel()

                self.exchange = await self.channel.declare_exchange(

                                    name=self.EXCHANGE_NAME,

                                    type='topic',

                                    durable=True

                                )

    
#### publish_batch

```python3
def publish_batch(
    self,
    json_list
) -> None
```

Publishes a batch of JSON messages to RabbitMQ queues based on sensor types.

This asynchronous method connects to a RabbitMQ server, declares queues dynamically
based on the `sensor_type` field in each message, binds the queues to an exchange,
and publishes the messages to the appropriate queues.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| json_list | list | A list of dictionaries, where each dictionary represents a <br>JSON message containing a `sensor_type` key and other data. | None |

**Raises:**

| Type | Description |
|---|---|
| Exception | If there is an issue with connecting to RabbitMQ, declaring queues,<br>or publishing messages. |

??? example "View Source"
            async def publish_batch(self, json_list) -> None:

                """

                Publishes a batch of JSON messages to RabbitMQ queues based on sensor types.

                This asynchronous method connects to a RabbitMQ server, declares queues dynamically

                based on the `sensor_type` field in each message, binds the queues to an exchange,

                and publishes the messages to the appropriate queues.

                Args:

                    json_list (list): A list of dictionaries, where each dictionary represents a 

                                      JSON message containing a `sensor_type` key and other data.

                Raises:

                    Exception: If there is an issue with connecting to RabbitMQ, declaring queues,

                               or publishing messages.

                Notes:

                    - The RabbitMQ connection URL is retrieved from the `RABBITMQ_URL` environment variable.

                    - The queues are declared as durable, ensuring they persist even if RabbitMQ restarts.

                    - The messages are published with a delivery mode of 2, making them persistent.

                    - The method uses asyncio to handle multiple tasks concurrently.

                """

                connection = await connect_robust(config('RABBITMQ_URL'))

                channel = await connection.channel()

                tasks = []

                for msg in json_list:

                    sensor_type = msg['sensor_type']

                    queue_name = f"{sensor_type}_queue"

                    await channel.declare_queue(queue_name, durable=True)

                    queue = await channel.declare_queue(queue_name, durable=True)

                    await queue.bind(self.EXCHANGE_NAME, routing_key=queue_name)

                    tasks.append(

                        self.exchange.publish(

                            Message(body=json.dumps(msg).encode(), delivery_mode=2),

                            routing_key=queue_name

                        )

                    )

                await asyncio.gather(*tasks)

                await connection.close()

    
#### publish_to_rabbitmq

```python3
def publish_to_rabbitmq(
    self,
    data_list
) -> None
```

Publishes a list of data to RabbitMQ with dynamically generated routing keys.

This method processes a list of data dictionaries, determines the appropriate
routing key for each data item based on its `sensor_type` and `device_id`, and
publishes the data to a RabbitMQ exchange.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| data_list | list | A list of dictionaries, where each dictionary represents<br>a data item to be published. Each dictionary must contain the following keys:<br>- 'device_id' (str): The unique identifier of the device, formatted as a<br>  string with parts separated by hyphens.<br>- 'sensor_type' (str): The type of sensor (e.g., 'temperature', 'humidity',<br>  'power_meter_...', etc.). | None |

**Raises:**

| Type | Description |
|---|---|
| KeyError | If a required key ('device_id' or 'sensor_type') is missing from a<br>data dictionary in the `data_list`. |
| Exception | If there is an issue with RabbitMQ operations (e.g., queue declaration,<br>binding, or publishing). |

??? example "View Source"
            def publish_to_rabbitmq(self, data_list) -> None:

                """

                Publishes a list of data to RabbitMQ with dynamically generated routing keys.

                This method processes a list of data dictionaries, determines the appropriate

                routing key for each data item based on its `sensor_type` and `device_id`, and

                publishes the data to a RabbitMQ exchange.

                Args:

                    data_list (list): A list of dictionaries, where each dictionary represents

                        a data item to be published. Each dictionary must contain the following keys:

                        - 'device_id' (str): The unique identifier of the device, formatted as a

                          string with parts separated by hyphens.

                        - 'sensor_type' (str): The type of sensor (e.g., 'temperature', 'humidity',

                          'power_meter_...', etc.).

                Routing Key Generation:

                    - For sensor types starting with 'power_meter_', the routing key suffix is "POW".

                    - For other sensor types, the suffix is determined by the `routing_key_map`.

                    - If the sensor type is not found in the `routing_key_map`, the suffix defaults

                      to "UNKNOWN".

                    - The final routing key is constructed by combining the first three parts of

                      the `device_id` with the suffix, separated by hyphens.

                RabbitMQ Operations:

                    - Declares a queue with the generated routing key.

                    - Binds the queue to the specified exchange using the routing key.

                    - Publishes the data to the exchange with the routing key.

                Raises:

                    KeyError: If a required key ('device_id' or 'sensor_type') is missing from a

                        data dictionary in the `data_list`.

                    Exception: If there is an issue with RabbitMQ operations (e.g., queue declaration,

                        binding, or publishing).

                Note:

                    This method assumes that `self.channel` is a valid RabbitMQ channel and

                    `self.EXCHANGE_NAME` is the name of the RabbitMQ exchange to publish to.

                """

                routing_key_map = {

                    'temperature': 'IAQ',

                    'humidity': 'IAQ',

                    'co2': 'IAQ',

                    'online_status': 'OCC',

                    'occupancy_status': 'OCC',

                    'sensitivity': 'OCC'

                }

                for data in data_list:

                    device_id_parts = data['device_id'].split('-')

                    sensor_type = data['sensor_type']

                    if sensor_type.startswith('power_meter_'):

                        routing_key_suffix = "POW"

                    else:

                        routing_key_suffix = routing_key_map.get(sensor_type, "UNKNOWN")

                    routing_key = '-'.join(device_id_parts[:3]) + f"-{routing_key_suffix}"

                    self.channel.queue_declare(queue=routing_key)

                    self.channel.queue_bind(exchange=self.EXCHANGE_NAME, queue=routing_key, routing_key=routing_key)

                    self.channel.basic_publish(exchange=self.EXCHANGE_NAME, routing_key=routing_key, body=json.dumps(data))

    
#### publish_to_supabase

```python3
def publish_to_supabase(
    self,
    data_list
) -> None
```

Publishes a list of sensor data to a Supabase table.

This method transforms the input data into the required format and uploads it
to the 'sensor_data_latest' table in Supabase. The transformation includes
mapping the input data to a dictionary with specific keys and converting the
timestamp to a Unix timestamp.

**Parameters:**

| Name | Type | Description | Default |
|---|---|---|---|
| data_list | list | A list of dictionaries, where each dictionary contains<br>the following keys:<br>- 'device_id' (str): The unique identifier of the device.<br>- 'sensor_type' (str): The type of sensor (e.g., temperature, humidity).<br>- 'datetime' (str): The ISO 8601 formatted datetime string.<br>- 'id' (int): The unique identifier for the data point.<br>- A key matching the value of 'sensor_type' (e.g., 'temperature'): The<br>  sensor reading value. | None |

**Raises:**

| Type | Description |
|---|---|
| ValueError | If the 'datetime' field in the input data cannot be parsed<br>into a valid datetime object. |

??? example "View Source"
            def publish_to_supabase(self, data_list) -> None:

                """

                Publishes a list of sensor data to a Supabase table.

                This method transforms the input data into the required format and uploads it

                to the 'sensor_data_latest' table in Supabase. The transformation includes

                mapping the input data to a dictionary with specific keys and converting the

                timestamp to a Unix timestamp.

                Args:

                    data_list (list): A list of dictionaries, where each dictionary contains

                        the following keys:

                        - 'device_id' (str): The unique identifier of the device.

                        - 'sensor_type' (str): The type of sensor (e.g., temperature, humidity).

                        - 'datetime' (str): The ISO 8601 formatted datetime string.

                        - 'id' (int): The unique identifier for the data point.

                        - A key matching the value of 'sensor_type' (e.g., 'temperature'): The

                          sensor reading value.

                Raises:

                    ValueError: If the 'datetime' field in the input data cannot be parsed

                        into a valid datetime object.

                Notes:

                    - The 'timestamp' field is derived from the 'datetime' field and is stored

                      as a Unix timestamp.

                    - The 'did' field is derived from the 'id' field and is stored as an integer.

                    - The 'upsert' operation ensures that existing records with the same

                      'device_id' and 'datapoint' are updated, while new records are inserted.

                """

                # transform data_list to a list of dictionaries with the required keys to match the Supabase table

                data_list = list(map(lambda x: {

                    'device_id': x['device_id'],

                    'datapoint': x['sensor_type'],

                    'value': x[x['sensor_type']],

                    'timestamp': int(datetime.fromisoformat(x['datetime']).timestamp()),

                    'datetime': x['datetime'],

                    'did': int(x['id'])}, data_list))

                self.supabase.table('sensor_data_latest').upsert(data_list, on_conflict='device_id, datapoint').execute()

    
#### run_simulation

```python3
def run_simulation(
    self
) -> None
```

Runs the IAQ (Indoor Air Quality) Sensor Simulator.

This asynchronous method initializes RabbitMQ, retrieves devices from Supabase, 
generates IoT data for each device, and publishes the data to both Supabase 
and RabbitMQ in batches. The simulation runs for a specified number of entries 
or until interrupted.

??? example "View Source"
            async def run_simulation(self) -> None:

                """

                Runs the IAQ (Indoor Air Quality) Sensor Simulator.

                This asynchronous method initializes RabbitMQ, retrieves devices from Supabase, 

                generates IoT data for each device, and publishes the data to both Supabase 

                and RabbitMQ in batches. The simulation runs for a specified number of entries 

                or until interrupted.

                """

                logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

                logging.info("🤖 IAQ Sensor Simulator started.")

                logging.info("🤖 RabbitMQ dashboard available at: http://localhost:15672")

                get_devices = self.get_devices_from_supabase()

                await self.init_rabbitmq()

                try:

                    max_entries = config('MAX_ENTRIES', default=1000, cast=int)

                    for _ in range(max_entries):

                        iaq_data_list = list(map(

                            lambda d: self.generate_iot_data(d['device_identifier'], d['id'], d['sensor_type']),

                            get_devices

                        ))

                        iaq_data_list = list(filter(None, iaq_data_list))

                        self.publish_to_supabase(iaq_data_list)

                        await self.publish_batch(iaq_data_list)

                        self.interval_total_seconds += self.interval_seconds

                        await asyncio.sleep(self.interval_seconds)

                except KeyboardInterrupt:

                    logging.info("IAQ Sensor Simulator stopped.")

                except Exception as e:

                    logging.error(f"Simulation error: {e}")

                finally:

                    await self.close_rabbitmq()

                    logging.info("Cleanup done. Bye!")