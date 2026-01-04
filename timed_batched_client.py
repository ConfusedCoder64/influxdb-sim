import time
import threading
from opcua import Client
from influxdb_client_3 import InfluxDBClient3

# --- Configuration ---
OPC_URL = "opc.tcp://localhost:4840"
INFLUX_URL = "http://localhost:8181"
TOKEN = "apiv3_9UrxnUA4yqnvtzELlnOpMdezNf8SjzmfibxkZrc-BRiQ2Mfhzvdj2mh6L12-BuisHJ6QWwfkhYdCUYL7t4W-LQ"
DB_NAME = "opcua_data"
SERVER_URI = "http://example.opcua.server"

influx_client = InfluxDBClient3(host=INFLUX_URL, token=TOKEN, database=DB_NAME)

class BatchedSubscriptionHandler:
    def __init__(self, node_map, batch_limit=50, flush_interval=2):
        self.node_map = node_map
        self.batch_limit = batch_limit
        self.flush_interval = flush_interval # Seconds
        self.batch = []
        self.cache = {name: None for name in node_map.values()}
        self.lock = threading.Lock() # Prevents timer and subscription from clashing
        self.last_flush = time.time()

    def flush_data(self):
        """Internal method to send current batch to InfluxDB"""
        with self.lock:
            if self.batch:
                try:
                    influx_client.write(record=self.batch)
                    print(f"\n[FLUSH] Sent {len(self.batch)} points (Timer/Limit reached)")
                    self.batch = []
                    self.last_flush = time.time()
                except Exception as e:
                    print(f"\n[ERROR] Flush failed: {e}")

    def datachange_notification(self, node, val, data):
        node_id_str = f"ns={node.nodeid.NamespaceIndex};i={node.nodeid.Identifier}"
        field_name = self.node_map.get(node_id_str, "unknown")
        
        self.cache[field_name] = float(val)
        
        # Ensure we have all values before starting
        if any(v is None for v in self.cache.values()):
            return

        # Add timestamp to prevent overwriting
        timestamp_ns = int(time.time() * 1e9)
        fields = ",".join([f"{name}={value}" for name, value in self.cache.items()])
        line_protocol = f"process_data,device=MashTank {fields} {timestamp_ns}"
        
        with self.lock:
            self.batch.append(line_protocol)
        
        # Check if batch is full
        if len(self.batch) >= self.batch_limit:
            self.flush_data()

def timer_worker(handler):
    """Background thread that flushes data every X seconds"""
    while True:
        time.sleep(1) # Check every second
        if time.time() - handler.last_flush >= handler.flush_interval:
            handler.flush_data()

# --- Connection Logic ---
opc_client = Client(OPC_URL)
try:
    opc_client.connect()
    idx = opc_client.get_namespace_index(SERVER_URI)
    objects = opc_client.get_objects_node()
    
    # Discovery
    for curr_node in objects:
        node = curr_node.get_child
    temp_node = objects.get_child([f"{idx}:MashTank", f"{idx}:temperature"])
    time_node = objects.get_child([f"{idx}:MashTank", f"{idx}:mashTime"])

    nodes_to_monitor = {
        f"ns={temp_node.nodeid.NamespaceIndex};i={temp_node.nodeid.Identifier}": "temperature",
        f"ns={time_node.nodeid.NamespaceIndex};i={time_node.nodeid.Identifier}": "mashTime"
    }

    # Initialize Handler (Flush every 50 points OR every 2 seconds)
    handler = BatchedSubscriptionHandler(nodes_to_monitor, batch_limit=50, flush_interval=2)
    
    # Start the background timer thread
    t = threading.Thread(target=timer_worker, args=(handler,), daemon=True)
    t.start()

    time_interval_ms = 100
    sub = opc_client.create_subscription(time_interval_ms, handler)
    sub.subscribe_data_change(temp_node)
    sub.subscribe_data_change(time_node)

    print("High-speed monitoring with Timed Flush active...")
    while True:
        time.sleep(1)

finally:
    opc_client.disconnect()